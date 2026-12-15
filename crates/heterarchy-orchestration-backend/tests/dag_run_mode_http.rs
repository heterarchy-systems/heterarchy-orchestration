//! End-to-end loopback HTTP acceptance tests for DAG-Run coordination (`/v1/workspaces/{id}/dag-runs/*`)
//! and East-West `Forge <-> Orchestration` bridge operations.
//!
//! Covers:
//! 1. Standalone DAG-run full lifecycle (`Coordinator` + `Share` authors + flat `(dag_run_id, seq)`
//!    structured event log + `Inherit` adversarial `Verifier` + `converged_diff_digest` quorum gate
//!    -> `Settled`), bearer auth (`401`/`403`), `deny_unknown_fields`, cross-workspace isolation,
//!    and `/Volumes/256.SSD/RustBuild` worktree rejection (`409 FORBIDDEN_SSD_BUILD_WORKTREE`).
//! 2. Sybil helper lineage self-review rejection (`403 WORKER_VERIFIER_SPAWN_FORBIDDEN`,
//!    `409 VERIFIER_MUST_INHERIT`, `409 SYBIL_LINEAGE_VIOLATION`, `409 SPAWN_DEPTH_EXCEEDED`),
//!    excluded model policy (`422 EXCLUDED_MODEL_FORBIDDEN`), 12-member cap (`409 MAX_MEMBERS_EXCEEDED`),
//!    and cascade kill (`POST .../members/{id}/kill`).
//! 3. Single-flight `POST .../turns/dispatch` (`HETERARCHY_DAG_RUN_ID` / `HETERARCHY_DAG_MEMBER_ID`
//!    env vars, `32`-event / `64 KiB` coalescing, quota exit `75` -> `SUSPENDED_QUOTA` preserving
//!    `committedSeenSeq == 0` -> `POST .../model-switch` -> `COMPLETED`) and `POST .../abort`
//!    terminating in-flight child groups while preserving `latestSnapshotId`.
//! 4. Live East-West `Forge` + `Orchestration` servers over loopback HTTP (`forge-create`,
//!    `turns/dispatch` with `forgeSessionId` auto-provision & auto-capture, `forge-converge`,
//!    quorum-fenced `forge-settle`, `DAG_RUN_SETTLED_KIND = 6` `autonomy-outbox/sync`, and live SSE
//!    `dag_run_changed`, `dag_run_member_state_changed`, `dag_run_event_posted`,
//!    `dag_run_verdict_recorded`, and `settlement_projected`).

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis, WorkspaceId};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenIssueRequest, McpTokenLabel, McpTokenRuntime, McpTokenService,
    McpTokenWorker,
};
use heterarchy_orchestration_backend::{
    BackendError, DagRunHostOptions,
    client::OrchestrationHttpClient,
    serve_with_runtime, serve_with_runtime_and_dag_run_options,
    wire::{
        AgentProfileCreateRequest, AgentProfileCreateResponse, ExecutionPreferenceWire,
        autonomy_loop::{
            ExecutionAuthorWire, ExecutionPermissionsWire, ExecutionTimeoutsWire,
            PrincipalIdentityWire,
        },
        dag_run::{
            AddDagRunMemberRequest, ConvergeDagRunRequest, ConvergeDagRunResponse,
            CreateDagRunRequest, CreateDagRunResponse, CreateDagRunVerificationPanelRequest,
            DagRunErrorResponse, DagRunEventsPageResponse, DagRunInspectionResponse,
            DagRunListResponse, DagRunMemberWire, DagRunVerdictWire, DagRunVerificationPanelWire,
            DispatchDagRunTurnRequest, DispatchDagRunTurnResponse, KillDagRunMemberRequest,
            KillDagRunMemberResponse, PostDagRunEventRequest, PostDagRunEventResponse,
            RecordDagRunVerdictRequest, SettleDagRunRequest, SwitchDagRunMemberModelRequest,
        },
    },
};
use heterarchy_orchestration_operations::{
    BrokerClusterConfig, DagRunAcceptanceCriterion, DagRunAcceptanceCriterionSource,
    DagRunCriterionObservationInput, DagRunCriterionStatus, DeclareDagRunAcceptanceCriteriaCommand,
    MAX_SNAPSHOT_COALESCED_BYTES, MAX_SNAPSHOT_COALESCED_EVENTS,
    RecordDagRunCriterionObservationsCommand,
};
use heterarchy_orchestration_runtime::{
    OrchestrationRuntime,
    access::OperatorPolicy,
    execution_supervisor::{CommandOverride, LocalProcessRunnerConfig},
};
use hyper::StatusCode;
use hyper::header::HeaderValue;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const READY_DEADLINE: Duration = Duration::from_secs(8);
const POLL_INTERVAL: Duration = Duration::from_millis(25);
const TOKEN_PEPPER: [u8; 32] = [0x6B; 32];

struct TempDir(PathBuf);

impl TempDir {
    fn create(label: &str) -> TestResult<Self> {
        let base = std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
            .map(PathBuf::from)
            .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
            .unwrap_or_else(|| PathBuf::from("/var/tmp"));
        let raw = base.join(format!("{label}-{}-{}", std::process::id(), Uuid::now_v7()));
        fs::create_dir_all(&raw)?;
        fs::set_permissions(&raw, fs::Permissions::from_mode(0o700))?;
        Ok(Self(raw.canonicalize()?))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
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

struct IssuedTokens {
    token_runtime: McpTokenRuntime,
    operator_bearer: String,
    non_operator_bearer: String,
    operator_principal: AuthenticatedPrincipal,
}

fn start_tokens(
    database_url: &heterarchy_orchestration_auth::PostgresDatabaseUrl,
) -> TestResult<IssuedTokens> {
    let catalog = McpTokenCatalog::open(database_url)?;
    let (client, worker) = McpTokenWorker::start(McpTokenService::new(TOKEN_PEPPER, catalog))?;
    let operator_issued = client.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("dag-run-operator".to_owned())?,
        TimestampMillis::new(1)?,
    ))?;
    let non_operator_issued = client.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("dag-run-non-operator".to_owned())?,
        TimestampMillis::new(2)?,
    ))?;
    let operator_bearer = format!("Bearer {}", operator_issued.reveal().as_str());
    let non_operator_bearer = format!("Bearer {}", non_operator_issued.reveal().as_str());
    let operator_principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        operator_issued.metadata().id().into_uuid(),
    ));
    Ok(IssuedTokens {
        token_runtime: McpTokenRuntime::from_parts(client, worker),
        operator_bearer,
        non_operator_bearer,
        operator_principal,
    })
}

fn reserve_loopback_addr() -> TestResult<SocketAddr> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    drop(listener);
    Ok(addr)
}

struct RunningDagRunBackend {
    dir: TempDir,
    _broker: FakeSingleNodeBroker,
    runtime: Arc<OrchestrationRuntime>,
    token_runtime: McpTokenRuntime,
    _pg_schema: heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema,
    address: SocketAddr,
    bearer: String,
    non_operator_bearer: String,
    cancellation: CancellationToken,
    server: JoinHandle<Result<(), BackendError>>,
}

impl RunningDagRunBackend {
    async fn start(label: &str) -> TestResult<Self> {
        let dir = TempDir::create(label)?;
        let broker = FakeSingleNodeBroker::start().await?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let database_url =
            heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let tokens = start_tokens(&database_url)?;
        let runtime_root = dir.path().join("runtime");
        fs::create_dir_all(&runtime_root)?;
        let runtime = Arc::new(
            OrchestrationRuntime::open_with_broker_cluster(
                &runtime_root,
                pg_schema.database_url(),
                broker.cluster_config()?,
            )?
            .with_operator_policy(OperatorPolicy::new(vec![tokens.operator_principal])?),
        );
        let address = reserve_loopback_addr()?;
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve_with_runtime(
            Arc::clone(&runtime),
            address,
            tokens.token_runtime.client(),
            None,
            cancellation.clone(),
        ));
        wait_for_ready(address).await?;
        Ok(Self {
            dir,
            _broker: broker,
            runtime,
            token_runtime: tokens.token_runtime,
            _pg_schema: pg_schema,
            address,
            bearer: tokens.operator_bearer,
            non_operator_bearer: tokens.non_operator_bearer,
            cancellation,
            server,
        })
    }

    async fn start_with_worker_shell(
        label: &str,
        shell_script: &str,
    ) -> TestResult<(Self, PathBuf)> {
        let dir = TempDir::create(label)?;
        let broker = FakeSingleNodeBroker::start().await?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let database_url =
            heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let tokens = start_tokens(&database_url)?;
        let raw_reveal = tokens
            .operator_bearer
            .strip_prefix("Bearer ")
            .ok_or("expected Bearer prefix")?;
        let worker_bearer_path = dir.path().join("worker.token");
        fs::write(&worker_bearer_path, format!("{raw_reveal}\n"))?;
        fs::set_permissions(&worker_bearer_path, fs::Permissions::from_mode(0o600))?;
        let worker_bearer_path = worker_bearer_path.canonicalize()?;

        let runtime_root = dir.path().join("runtime");
        fs::create_dir_all(&runtime_root)?;
        let runtime = Arc::new(
            OrchestrationRuntime::open_with_broker_cluster(
                &runtime_root,
                pg_schema.database_url(),
                broker.cluster_config()?,
            )?
            .with_operator_policy(OperatorPolicy::new(vec![tokens.operator_principal])?),
        );
        let runner_cfg = LocalProcessRunnerConfig::new()
            .with_command_override(CommandOverride::new("/bin/sh", ["-c", shell_script]));
        let dag_run_options = DagRunHostOptions::default()
            .with_worker_bearer_file(worker_bearer_path.clone())
            .with_process_runner_config(runner_cfg);

        let address = reserve_loopback_addr()?;
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve_with_runtime_and_dag_run_options(
            Arc::clone(&runtime),
            address,
            tokens.token_runtime.client(),
            None,
            dag_run_options,
            cancellation.clone(),
        ));
        wait_for_ready(address).await?;
        Ok((
            Self {
                dir,
                _broker: broker,
                runtime,
                token_runtime: tokens.token_runtime,
                _pg_schema: pg_schema,
                address,
                bearer: tokens.operator_bearer,
                non_operator_bearer: tokens.non_operator_bearer,
                cancellation,
                server,
            },
            worker_bearer_path,
        ))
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
        if let Ok((status, body)) = send_http_raw(address, "GET", "/ready", None, b"").await
            && status == StatusCode::OK
        {
            let payload: Value = serde_json::from_slice(&body)?;
            if payload.get("status").and_then(Value::as_str) == Some("ready") {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for /ready on {address}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

fn find_double_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n")
}

fn decode_chunked_body(mut rest: &[u8]) -> TestResult<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let line_end = rest
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or("malformed chunk header")?;
        let size_hex = std::str::from_utf8(&rest[..line_end])?.trim();
        let size = usize::from_str_radix(size_hex, 16)?;
        rest = &rest[line_end + 2..];
        if size == 0 {
            break;
        }
        if rest.len() < size + 2 {
            return Err("truncated chunk payload".into());
        }
        out.extend_from_slice(&rest[..size]);
        rest = &rest[size + 2..];
    }
    Ok(out)
}

async fn send_http_raw(
    address: SocketAddr,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: &[u8],
) -> TestResult<(StatusCode, Vec<u8>)> {
    let mut socket = TcpStream::connect(address).await?;
    let auth_header =
        bearer.map_or_else(String::new, |token| format!("Authorization: {token}\r\n"));
    let body_len = body.len();
    let content_headers = if body.is_empty() {
        String::new()
    } else {
        format!("Content-Type: application/json\r\nContent-Length: {body_len}\r\n")
    };
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_header}{content_headers}Connection: close\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await?;
    if !body.is_empty() {
        socket.write_all(body).await?;
    }
    socket.flush().await?;
    let mut raw = Vec::new();
    socket.read_to_end(&mut raw).await?;
    let split_at = find_double_crlf(&raw).ok_or("missing HTTP response header delimiter")?;
    let header_str = std::str::from_utf8(&raw[..split_at])?;
    let status_code: u16 = header_str
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or("missing HTTP status code")?
        .parse()?;
    let status = StatusCode::from_u16(status_code)?;
    let raw_body = &raw[split_at + 4..];
    let is_chunked = header_str.lines().any(|line| {
        line.split_once(':').is_some_and(|(k, v)| {
            k.eq_ignore_ascii_case("transfer-encoding") && v.trim().eq_ignore_ascii_case("chunked")
        })
    });
    let decoded = if is_chunked {
        decode_chunked_body(raw_body)?
    } else {
        raw_body.to_vec()
    };
    Ok((status, decoded))
}

async fn request_json<Req, Resp>(
    backend: &RunningDagRunBackend,
    method: &str,
    path: &str,
    request: &Req,
) -> TestResult<(StatusCode, Resp)>
where
    Req: Serialize,
    Resp: DeserializeOwned,
{
    let payload = serde_json::to_vec(request)?;
    let (status, body) = send_http_raw(
        backend.address,
        method,
        path,
        Some(&backend.bearer),
        &payload,
    )
    .await?;
    let parsed = serde_json::from_slice::<Resp>(&body).map_err(|err| {
        let preview = String::from_utf8_lossy(&body);
        format!("failed decoding {method} {path} (status {status}): {err}; body={preview}")
    })?;
    Ok((status, parsed))
}

async fn get_json<Resp: DeserializeOwned>(
    backend: &RunningDagRunBackend,
    path: &str,
) -> TestResult<(StatusCode, Resp)> {
    let (status, body) =
        send_http_raw(backend.address, "GET", path, Some(&backend.bearer), b"").await?;
    let parsed = serde_json::from_slice::<Resp>(&body).map_err(|err| {
        let preview = String::from_utf8_lossy(&body);
        format!("failed decoding GET {path} (status {status}): {err}; body={preview}")
    })?;
    Ok((status, parsed))
}

fn non_placeholder_oid(seed: u8) -> String {
    format!("{seed:02x}23456789abcdef0123456789abcdef01234567")
}

fn non_placeholder_digest(seed: u8) -> String {
    format!("{seed:02x}112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
}

fn author_identity_wire(seed: u128) -> ExecutionAuthorWire {
    ExecutionAuthorWire {
        profile_id: Uuid::from_u128(0xA000 + seed).to_string(),
        participant_id: Uuid::from_u128(0xB000 + seed).to_string(),
        principal: PrincipalIdentityWire {
            kind: "direct_token".to_owned(),
            id: Uuid::from_u128(0xC000 + seed).to_string(),
        },
    }
}

fn standalone_run_request(request_id: Uuid, title: &str) -> CreateDagRunRequest {
    CreateDagRunRequest {
        request_id: request_id.to_string(),
        title: title.to_owned(),
        max_members: 12,
        max_spawn_depth: 4,
        max_total_turns: 256,
        required_verifier_quorum: 1,
        baseline_commit_oid: non_placeholder_oid(0x12),
        baseline_tree_blake3_hex: non_placeholder_digest(0xa1),
        scope: None,
        excluded_models: Vec::new(),
        staffing_policy: None,
    }
}

async fn add_member_over_http(
    backend: &RunningDagRunBackend,
    workspace_id: Uuid,
    dag_run_id: Uuid,
    req: &AddDagRunMemberRequest,
) -> TestResult<DagRunMemberWire> {
    let path = format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members");
    let (status, member): (_, DagRunMemberWire) = request_json(backend, "POST", &path, req).await?;
    assert_eq!(status, StatusCode::CREATED);
    Ok(member)
}

async fn create_live_profile(
    backend: &RunningDagRunBackend,
    stable_name: &str,
    model_id: &str,
) -> TestResult<(Uuid, i64)> {
    let (status, created): (_, AgentProfileCreateResponse) = request_json(
        backend,
        "POST",
        "/internal/v1/agent-profiles",
        &AgentProfileCreateRequest {
            request_id: Uuid::now_v7().to_string(),
            stable_name: stable_name.to_owned(),
            display_name: format!("Profile {stable_name}"),
            preferred_model: Some(model_id.to_owned()),
            preferred_reasoning: Some("high".to_owned()),
            persona_skill_id: None,
            base_capabilities: vec!["rust".to_owned()],
            execution_preference: Some(ExecutionPreferenceWire {
                cli_engine: "codex".to_owned(),
                preferred_model: model_id.to_owned(),
                preferred_reasoning: Some("high".to_owned()),
                capabilities: vec!["rust".to_owned()],
                role_prompt_digest_hex: None,
            }),
        },
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    Ok((created.profile.profile_id, created.profile.revision))
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn e2e_1_standalone_dag_run_full_lifecycle_auth_boundary_and_quorum_settlement() -> TestResult
{
    let backend = RunningDagRunBackend::start("dag-run-e2e1").await?;
    let workspace_id = Uuid::from_u128(0xE101);
    let create_path = format!("/v1/workspaces/{workspace_id}/dag-runs");

    // Auth & unknown-field rejection guards.
    let raw_create = serde_json::to_vec(&standalone_run_request(Uuid::now_v7(), "Auth Check"))?;
    let (unauth_status, _) =
        send_http_raw(backend.address, "POST", &create_path, None, &raw_create).await?;
    assert_eq!(unauth_status, StatusCode::UNAUTHORIZED);

    let (forbid_status, forbid_raw) = send_http_raw(
        backend.address,
        "POST",
        &create_path,
        Some(&backend.non_operator_bearer),
        &raw_create,
    )
    .await?;
    assert_eq!(forbid_status, StatusCode::FORBIDDEN);
    let forbid_err: DagRunErrorResponse = serde_json::from_slice(&forbid_raw)?;
    assert_eq!(forbid_err.code, "FORBIDDEN");

    let mut unknown_json =
        serde_json::to_value(standalone_run_request(Uuid::now_v7(), "Unknown Field"))?;
    unknown_json["unexpectedField"] = Value::String("rejected".to_owned());
    let (unknown_status, _) = send_http_raw(
        backend.address,
        "POST",
        &create_path,
        Some(&backend.bearer),
        &serde_json::to_vec(&unknown_json)?,
    )
    .await?;
    assert!(matches!(
        unknown_status,
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
    ));

    // Create + idempotent replay + list + cross-workspace isolation.
    let create_req = standalone_run_request(Uuid::now_v7(), "Standalone DAG-Run E2E");
    let (create_status, created): (_, CreateDagRunResponse) =
        request_json(&backend, "POST", &create_path, &create_req).await?;
    assert_eq!(create_status, StatusCode::CREATED);
    assert_eq!(created.run.state, "ACTIVE");
    assert_eq!(created.run.execution_plan, "GRAPH");
    assert_eq!(created.run.staffing_policy, "AUTO");
    assert!(!created.run.replayed);
    let run_id = created.run.dag_run_id;

    let (replay_status, replayed): (_, CreateDagRunResponse) =
        request_json(&backend, "POST", &create_path, &create_req).await?;
    assert_eq!(replay_status, StatusCode::OK);
    assert!(replayed.run.replayed);
    assert_eq!(replayed.run.dag_run_id, run_id);

    let (list_status, listed): (_, DagRunListResponse) = get_json(&backend, &create_path).await?;
    assert_eq!(list_status, StatusCode::OK);
    assert_eq!(listed.runs.len(), 1);

    let foreign_ws = Uuid::from_u128(0xE199);
    let (foreign_status, _): (_, Value) = get_json(
        &backend,
        &format!("/v1/workspaces/{foreign_ws}/dag-runs/{run_id}"),
    )
    .await?;
    assert_eq!(foreign_status, StatusCode::NOT_FOUND);

    // Reject `/Volumes/256.SSD/RustBuild` worktree paths fail-closed.
    let members_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/members");
    let (ssd_status, ssd_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &members_path,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "ssd-violator".to_owned(),
            role_kind: "WORKER".to_owned(),
            parent_member_id: None,
            workspace_mode: "SHARE".to_owned(),
            worktree_path: Some("/Volumes/256.SSD/RustBuild/orchestration/bad-wt".to_owned()),
            identity: author_identity_wire(90),
        },
    )
    .await?;
    assert_eq!(ssd_status, StatusCode::CONFLICT);
    assert_eq!(ssd_err.code, "FORBIDDEN_SSD_BUILD_WORKTREE");

    // Admit Coordinator, 2 Share Workers, and 1 Inherit Verifier.
    let coord = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::from_u128(0xE110).to_string(),
            roster_name: "coordinator".to_owned(),
            role_kind: "COORDINATOR".to_owned(),
            parent_member_id: None,
            workspace_mode: "INHERIT".to_owned(),
            worktree_path: None,
            identity: author_identity_wire(10),
        },
    )
    .await?;
    let worker_a = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::from_u128(0xE111).to_string(),
            roster_name: "author-a".to_owned(),
            role_kind: "WORKER".to_owned(),
            parent_member_id: Some(coord.member_id.to_string()),
            workspace_mode: "SHARE".to_owned(),
            worktree_path: Some("/var/tmp/forge-dag-run/e1-author-a".to_owned()),
            identity: author_identity_wire(11),
        },
    )
    .await?;
    let worker_b = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::from_u128(0xE112).to_string(),
            roster_name: "author-b".to_owned(),
            role_kind: "WORKER".to_owned(),
            parent_member_id: Some(coord.member_id.to_string()),
            workspace_mode: "SHARE".to_owned(),
            worktree_path: Some("/var/tmp/forge-dag-run/e1-author-b".to_owned()),
            identity: author_identity_wire(12),
        },
    )
    .await?;
    let verifier = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::from_u128(0xE113).to_string(),
            roster_name: "verifier-1".to_owned(),
            role_kind: "VERIFIER".to_owned(),
            parent_member_id: None,
            workspace_mode: "INHERIT".to_owned(),
            worktree_path: None,
            identity: author_identity_wire(13),
        },
    )
    .await?;
    let verifier_two = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::from_u128(0xE114).to_string(),
            roster_name: "verifier-2".to_owned(),
            role_kind: "VERIFIER".to_owned(),
            parent_member_id: None,
            workspace_mode: "INHERIT".to_owned(),
            worktree_path: None,
            identity: author_identity_wire(14),
        },
    )
    .await?;

    // Post structured events and verify @mention wakeup + incremental `afterSeq` pagination.
    let events_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/events");
    let (ev1_status, ev1): (_, PostDagRunEventResponse) = request_json(
        &backend,
        "POST",
        &events_path,
        &PostDagRunEventRequest {
            event_id: Uuid::now_v7().to_string(),
            author_member_id: Some(coord.member_id.to_string()),
            body: "@author-a implement parser slice".to_owned(),
        },
    )
    .await?;
    assert_eq!(ev1_status, StatusCode::CREATED);
    assert_eq!(ev1.event.seq, 1);
    assert_eq!(ev1.woken_member_ids, vec![worker_a.member_id]);

    let (ev2_status, ev2): (_, PostDagRunEventResponse) = request_json(
        &backend,
        "POST",
        &events_path,
        &PostDagRunEventRequest {
            event_id: Uuid::now_v7().to_string(),
            author_member_id: Some(coord.member_id.to_string()),
            body: "@author-b implement formatter slice".to_owned(),
        },
    )
    .await?;
    assert_eq!(ev2_status, StatusCode::CREATED);
    assert_eq!(ev2.event.seq, 2);
    assert_eq!(ev2.woken_member_ids, vec![worker_b.member_id]);

    let (page_status, page): (_, DagRunEventsPageResponse) =
        get_json(&backend, &format!("{events_path}?afterSeq=1&limit=10")).await?;
    assert_eq!(page_status, StatusCode::OK);
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].seq, 2);

    // Stage candidate convergence -> reject settle before verdict -> accept verdict -> settle.
    let converged_oid = non_placeholder_oid(0x45);
    let converged_tree = non_placeholder_digest(0xb2);
    let converged_diff = non_placeholder_digest(0xc3);
    let converge_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/converge");
    let (conv_status, staged): (_, ConvergeDagRunResponse) = request_json(
        &backend,
        "POST",
        &converge_path,
        &ConvergeDagRunRequest {
            request_id: Uuid::now_v7().to_string(),
            converged_commit_oid: converged_oid,
            converged_tree_blake3_hex: converged_tree,
            converged_diff_digest_hex: converged_diff.clone(),
            target_state: Some("CANDIDATE_READY".to_owned()),
            stage_candidate_only: true,
        },
    )
    .await?;
    assert_eq!(conv_status, StatusCode::OK);
    assert_eq!(staged.run.state, "CANDIDATE_READY");
    assert!(!staged.settled);

    let settle_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/settle");
    let (premature_status, premature_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &settle_path,
        &SettleDagRunRequest {
            request_id: Uuid::now_v7().to_string(),
        },
    )
    .await?;
    assert_eq!(premature_status, StatusCode::CONFLICT);
    assert_eq!(premature_err.code, "REVIEW_NOT_ACCEPTED");

    let panel_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/panels");
    let (panel_status, panel): (_, DagRunVerificationPanelWire) = request_json(
        &backend,
        "POST",
        &panel_path,
        &CreateDagRunVerificationPanelRequest {
            request_id: Uuid::now_v7().to_string(),
            author_member_ids: vec![
                worker_a.member_id.to_string(),
                worker_b.member_id.to_string(),
            ],
            verifier_member_ids: vec![
                verifier.member_id.to_string(),
                verifier_two.member_id.to_string(),
            ],
            required_quorum: 1,
        },
    )
    .await?;
    assert_eq!(panel_status, StatusCode::CREATED);

    let verdicts_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/verdicts");
    let (stale_verdict_status, _): (_, DagRunVerdictWire) = request_json(
        &backend,
        "POST",
        &verdicts_path,
        &RecordDagRunVerdictRequest {
            request_id: Uuid::now_v7().to_string(),
            panel_id: Some(panel.panel_id.to_string()),
            verifier_member_id: verifier.member_id.to_string(),
            outcome: "ACCEPTED".to_owned(),
            reviewed_diff_digest_hex: non_placeholder_digest(0xff),
            rationale: "wrong digest".to_owned(),
        },
    )
    .await?;
    assert_eq!(stale_verdict_status, StatusCode::CREATED);

    // Stale/mismatched verdict digest does NOT satisfy convergence gate on settle.
    let (mismatch_settle_status, mismatch_settle_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &settle_path,
        &SettleDagRunRequest {
            request_id: Uuid::now_v7().to_string(),
        },
    )
    .await?;
    assert_eq!(mismatch_settle_status, StatusCode::CONFLICT);
    assert_eq!(mismatch_settle_err.code, "VERDICT_DIFF_DIGEST_MISMATCH");

    let (verdict_status, verdict): (_, DagRunVerdictWire) = request_json(
        &backend,
        "POST",
        &verdicts_path,
        &RecordDagRunVerdictRequest {
            request_id: Uuid::now_v7().to_string(),
            panel_id: Some(panel.panel_id.to_string()),
            verifier_member_id: verifier_two.member_id.to_string(),
            outcome: "ACCEPTED".to_owned(),
            reviewed_diff_digest_hex: converged_diff,
            rationale: "verified converged diff".to_owned(),
        },
    )
    .await?;
    assert_eq!(verdict_status, StatusCode::CREATED);
    assert_eq!(verdict.outcome, "ACCEPTED");

    // Converging to SETTLED while a declared acceptance criterion is not observed as MET is
    // refused before the candidate-ready transition: the run keeps its state and revision.
    let typed_workspace_id = WorkspaceId::from_uuid(workspace_id);
    backend.runtime.declare_dag_run_acceptance_criteria(
        &DeclareDagRunAcceptanceCriteriaCommand {
            workspace_id: typed_workspace_id,
            dag_run_id: run_id,
            source: DagRunAcceptanceCriterionSource::Request,
            criteria: vec![DagRunAcceptanceCriterion::try_new(
                "parser-tests",
                "parser and formatter slices pass their focused tests",
            )?],
            declared_at_ms: 1,
        },
    )??;
    let run_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}");
    let (_, before): (_, DagRunInspectionResponse) = get_json(&backend, &run_path).await?;
    let (unmet_status, unmet_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &converge_path,
        &ConvergeDagRunRequest {
            request_id: Uuid::now_v7().to_string(),
            converged_commit_oid: before
                .run
                .converged_commit_oid
                .clone()
                .ok_or("missing converged commit")?,
            converged_tree_blake3_hex: before
                .run
                .converged_tree_blake3_hex
                .clone()
                .ok_or("missing converged tree")?,
            converged_diff_digest_hex: before
                .run
                .converged_diff_digest_hex
                .clone()
                .ok_or("missing converged diff")?,
            target_state: Some("SETTLED".to_owned()),
            stage_candidate_only: false,
        },
    )
    .await?;
    assert_eq!(unmet_status, StatusCode::CONFLICT);
    assert_eq!(unmet_err.code, "INVALID_STATE_TRANSITION");
    let (_, after): (_, DagRunInspectionResponse) = get_json(&backend, &run_path).await?;
    assert_eq!(after.run.state, before.run.state);
    assert_eq!(after.run.revision, before.run.revision);

    backend.runtime.record_dag_run_criterion_observations(
        &RecordDagRunCriterionObservationsCommand {
            workspace_id: typed_workspace_id,
            dag_run_id: run_id,
            attempt_token: "c0ffee".to_owned(),
            observations: vec![DagRunCriterionObservationInput {
                criterion_id: "parser-tests".to_owned(),
                verifier_member_id: verifier_two.member_id,
                status: DagRunCriterionStatus::Met,
                evidence: "ran the parser and formatter test filters: all passed".to_owned(),
            }],
            recorded_at_ms: 2,
        },
    )??;

    let (settled_status, settled): (_, ConvergeDagRunResponse) = request_json(
        &backend,
        "POST",
        &settle_path,
        &SettleDagRunRequest {
            request_id: Uuid::now_v7().to_string(),
        },
    )
    .await?;
    assert_eq!(settled_status, StatusCode::OK);
    assert!(settled.settled);
    assert_eq!(settled.run.state, "SETTLED");
    assert!(settled.gate.is_some());

    backend.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn e2e_2_sybil_helper_lineage_spawn_depth_excluded_models_and_cascade_kill_fail_closed()
-> TestResult {
    let backend = RunningDagRunBackend::start("dag-run-e2e2").await?;
    let workspace_id = Uuid::from_u128(0xE202);
    let create_path = format!("/v1/workspaces/{workspace_id}/dag-runs");

    let mut run_req = standalone_run_request(Uuid::now_v7(), "Sybil & Policy Guards");
    run_req.max_members = 12;
    run_req.max_spawn_depth = 2;
    run_req.excluded_models = vec!["claude".to_owned()];
    let (_, created): (_, CreateDagRunResponse) =
        request_json(&backend, "POST", &create_path, &run_req).await?;
    let run_id = created.run.dag_run_id;
    let members_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/members");

    let (allowed_profile, _) = create_live_profile(&backend, "allowed-codex", "gpt-6-luna").await?;
    let (excluded_profile, _) =
        create_live_profile(&backend, "excluded-claude", "claude-opus-5-5").await?;

    let mut coord_id = author_identity_wire(1);
    coord_id.profile_id = allowed_profile.to_string();
    let coord = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "coordinator".to_owned(),
            role_kind: "COORDINATOR".to_owned(),
            parent_member_id: None,
            workspace_mode: "INHERIT".to_owned(),
            worktree_path: None,
            identity: coord_id,
        },
    )
    .await?;

    // Excluded model fails closed with 422 EXCLUDED_MODEL_FORBIDDEN.
    let mut bad_model_id = author_identity_wire(2);
    bad_model_id.profile_id = excluded_profile.to_string();
    let (excl_status, excl_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &members_path,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "excluded-worker".to_owned(),
            role_kind: "WORKER".to_owned(),
            parent_member_id: Some(coord.member_id.to_string()),
            workspace_mode: "SHARE".to_owned(),
            worktree_path: None,
            identity: bad_model_id,
        },
    )
    .await?;
    assert_eq!(excl_status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(excl_err.code, "EXCLUDED_MODEL_FORBIDDEN");

    let mut worker_ident = author_identity_wire(3);
    worker_ident.profile_id = allowed_profile.to_string();
    let worker = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "worker-1".to_owned(),
            role_kind: "WORKER".to_owned(),
            parent_member_id: Some(coord.member_id.to_string()),
            workspace_mode: "SHARE".to_owned(),
            worktree_path: None,
            identity: worker_ident.clone(),
        },
    )
    .await?;

    // Worker spawning Verifier -> 403 WORKER_VERIFIER_SPAWN_FORBIDDEN.
    let mut v_ident = author_identity_wire(4);
    v_ident.profile_id = allowed_profile.to_string();
    let (wv_status, wv_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &members_path,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "illegal-verifier".to_owned(),
            role_kind: "VERIFIER".to_owned(),
            parent_member_id: Some(worker.member_id.to_string()),
            workspace_mode: "INHERIT".to_owned(),
            worktree_path: None,
            identity: v_ident.clone(),
        },
    )
    .await?;
    assert_eq!(wv_status, StatusCode::FORBIDDEN);
    assert_eq!(wv_err.code, "WORKER_VERIFIER_SPAWN_FORBIDDEN");

    // Verifier with SHARE workspaceMode -> 409 VERIFIER_MUST_INHERIT.
    let (vm_status, vm_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &members_path,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "share-verifier".to_owned(),
            role_kind: "VERIFIER".to_owned(),
            parent_member_id: None,
            workspace_mode: "SHARE".to_owned(),
            worktree_path: None,
            identity: v_ident,
        },
    )
    .await?;
    assert_eq!(vm_status, StatusCode::CONFLICT);
    assert_eq!(vm_err.code, "VERIFIER_MUST_INHERIT");

    // Sybil verifier sharing participant_id with author -> 409 SYBIL_LINEAGE_VIOLATION on panel.
    let mut sybil_ident = author_identity_wire(5);
    sybil_ident.profile_id = allowed_profile.to_string();
    sybil_ident
        .participant_id
        .clone_from(&worker_ident.participant_id);
    let sybil_verifier = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "sybil-verifier".to_owned(),
            role_kind: "VERIFIER".to_owned(),
            parent_member_id: None,
            workspace_mode: "INHERIT".to_owned(),
            worktree_path: None,
            identity: sybil_ident,
        },
    )
    .await?;
    let panel_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{run_id}/panels");
    let (sybil_status, sybil_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &panel_path,
        &CreateDagRunVerificationPanelRequest {
            request_id: Uuid::now_v7().to_string(),
            author_member_ids: vec![worker.member_id.to_string()],
            verifier_member_ids: vec![sybil_verifier.member_id.to_string()],
            required_quorum: 1,
        },
    )
    .await?;
    assert_eq!(sybil_status, StatusCode::CONFLICT);
    assert_eq!(sybil_err.code, "SYBIL_LINEAGE_VIOLATION");

    // Helper at depth 2 succeeds; grandchild helper at depth 3 (> max_spawn_depth=2) -> 409 SPAWN_DEPTH_EXCEEDED.
    let mut helper_ident = author_identity_wire(6);
    helper_ident.profile_id = allowed_profile.to_string();
    let helper = add_member_over_http(
        &backend,
        workspace_id,
        run_id,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "helper-depth2".to_owned(),
            role_kind: "HELPER".to_owned(),
            parent_member_id: Some(worker.member_id.to_string()),
            workspace_mode: "SHARE".to_owned(),
            worktree_path: None,
            identity: helper_ident.clone(),
        },
    )
    .await?;
    assert_eq!(helper.spawn_depth, 2);

    let (depth_status, depth_err): (_, DagRunErrorResponse) = request_json(
        &backend,
        "POST",
        &members_path,
        &AddDagRunMemberRequest {
            member_id: Uuid::now_v7().to_string(),
            roster_name: "helper-depth3".to_owned(),
            role_kind: "HELPER".to_owned(),
            parent_member_id: Some(helper.member_id.to_string()),
            workspace_mode: "SHARE".to_owned(),
            worktree_path: None,
            identity: helper_ident,
        },
    )
    .await?;
    assert_eq!(depth_status, StatusCode::CONFLICT);
    assert_eq!(depth_err.code, "SPAWN_DEPTH_EXCEEDED");

    // Killing parent worker cascade-kills child helper.
    let kill_path = format!(
        "/v1/workspaces/{workspace_id}/dag-runs/{run_id}/members/{}/kill",
        worker.member_id
    );
    let (kill_status, killed): (_, KillDagRunMemberResponse) =
        request_json(&backend, "POST", &kill_path, &KillDagRunMemberRequest {}).await?;
    assert_eq!(kill_status, StatusCode::OK);
    assert_eq!(killed.killed_members.len(), 2);
    assert!(
        killed
            .killed_members
            .iter()
            .all(|m| m.member_state == "KILLED")
    );

    backend.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn e2e_3_single_flight_dispatch_worker_env_quota_model_switch_and_abort_pgid_reaping()
-> TestResult {
    let shell_script = r#"
env_dump="$PWD/captured_env.txt"
env > "$env_dump"
if [ -f "$PWD/fail_quota_once" ]; then
    rm -f "$PWD/fail_quota_once"
    exit 75
fi
if [ -f "$PWD/block_for_abort" ]; then
    sleep 30
fi
printf 'turn ok\n'
"#;
    let (backend, _bearer_file) =
        RunningDagRunBackend::start_with_worker_shell("dag-run-e2e3", shell_script).await?;
    let worktree = backend.dir.path().join("worktree");
    fs::create_dir_all(&worktree)?;
    fs::write(worktree.join("fail_quota_once"), "1\n")?;

    let workspace_id = Uuid::from_u128(0xE303);
    let auth = HeaderValue::from_str(&backend.bearer)?;
    let client = OrchestrationHttpClient::new(backend.address, Duration::from_secs(10))?;

    let (primary_profile, _) =
        create_live_profile(&backend, "e3-primary-worker", "gpt-6-luna").await?;
    let (fallback_profile, _) =
        create_live_profile(&backend, "e3-fallback-worker", "gpt-6.2-astra").await?;

    let created = client
        .create_dag_run(
            &auth,
            workspace_id,
            &standalone_run_request(Uuid::now_v7(), "Dispatch Quota & Coalescing"),
        )
        .await?;
    let run_id = created.run.dag_run_id;

    let mut worker_ident = author_identity_wire(0x31);
    worker_ident.profile_id = primary_profile.to_string();
    let worker = client
        .add_dag_run_member(
            &auth,
            workspace_id,
            run_id,
            &AddDagRunMemberRequest {
                member_id: Uuid::now_v7().to_string(),
                roster_name: "worker-1".to_owned(),
                role_kind: "WORKER".to_owned(),
                parent_member_id: None,
                workspace_mode: "SHARE".to_owned(),
                worktree_path: Some(worktree.to_string_lossy().into_owned()),
                identity: worker_ident,
            },
        )
        .await?;

    // Post 35 @mention events to prove `MAX_SNAPSHOT_COALESCED_EVENTS = 32` single-batch cap.
    for idx in 1..=35 {
        let _ = client
            .post_dag_run_event(
                &auth,
                workspace_id,
                run_id,
                &PostDagRunEventRequest {
                    event_id: Uuid::now_v7().to_string(),
                    author_member_id: None,
                    body: format!("@worker-1 event #{idx}"),
                },
            )
            .await?;
    }

    let make_dispatch_req = || -> TestResult<DispatchDagRunTurnRequest> {
        let now_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        Ok(DispatchDagRunTurnRequest {
            snapshot_request_id: Uuid::now_v7().to_string(),
            snapshot_id: Uuid::now_v7().to_string(),
            activity_id: Uuid::now_v7().to_string(),
            default_worktree_path: worktree.to_string_lossy().into_owned(),
            lease_id: Uuid::now_v7().to_string(),
            lease_revision: 1,
            lease_expires_at_ms: now_ms + 300_000,
            mcp_grant: None,
            permissions: ExecutionPermissionsWire {
                allow_workspace_write: true,
                allow_local_shell: true,
                allow_network: false,
            },
            timeouts: ExecutionTimeoutsWire {
                startup_timeout_ms: 5_000,
                execution_timeout_ms: 15_000,
                termination_grace_ms: 2_000,
            },
            dispatched_at_ms: Some(now_ms),
            clean_exit_output_commit_oid: None,
            clean_exit_output_tree_blake3_hex: None,
            forge_session_id: None,
            allow_subagents: false,
        })
    };

    // Attempt 1 exits 75 -> SUSPENDED_QUOTA while retaining committed_seen_seq == 0!
    let quota_turn: DispatchDagRunTurnResponse = client
        .dispatch_dag_run_member_turn(
            &auth,
            workspace_id,
            run_id,
            worker.member_id,
            &make_dispatch_req()?,
        )
        .await?;
    assert_eq!(
        quota_turn.claimed_batch.events.len(),
        MAX_SNAPSHOT_COALESCED_EVENTS
    );
    assert!(quota_turn.claimed_batch.total_body_bytes <= MAX_SNAPSHOT_COALESCED_BYTES);
    assert_eq!(quota_turn.disposition.kind, "SUSPENDED_QUOTA");
    assert_eq!(quota_turn.disposition.member.committed_seen_seq, 0);

    let env_dump = fs::read_to_string(worktree.join("captured_env.txt"))?;
    assert!(env_dump.contains(&format!("HETERARCHY_DAG_RUN_ID={run_id}")));
    assert!(env_dump.contains(&format!("HETERARCHY_DAG_MEMBER_ID={}", worker.member_id)));

    // Switch model on SUSPENDED_QUOTA member -> WAKE_QUEUED with committed_seen_seq == 0 intact.
    let switched = client
        .switch_dag_run_member_model(
            &auth,
            workspace_id,
            run_id,
            worker.member_id,
            &SwitchDagRunMemberModelRequest {
                new_profile_id: Some(fallback_profile.to_string()),
                request_id: None,
                profile_id: None,
                expected_profile_revision: None,
                new_preference: None,
            },
        )
        .await?;
    assert_eq!(switched.member.member_state, "WAKE_QUEUED");
    assert_eq!(switched.member.committed_seen_seq, 0);
    assert_eq!(
        switched.resolved_preference.preferred_model,
        "gpt-6.2-astra"
    );

    // Attempt 2 drains first 32 events; Attempt 3 drains remaining 3 events -> WAITING (seen=35).
    let turn2 = client
        .dispatch_dag_run_member_turn(
            &auth,
            workspace_id,
            run_id,
            worker.member_id,
            &make_dispatch_req()?,
        )
        .await?;
    assert_eq!(turn2.disposition.kind, "COMPLETED");
    assert_eq!(turn2.disposition.member.committed_seen_seq, 32);
    assert_eq!(turn2.disposition.member.member_state, "WAKE_QUEUED");

    let turn3 = client
        .dispatch_dag_run_member_turn(
            &auth,
            workspace_id,
            run_id,
            worker.member_id,
            &make_dispatch_req()?,
        )
        .await?;
    assert_eq!(turn3.disposition.kind, "COMPLETED");
    assert_eq!(turn3.disposition.member.committed_seen_seq, 35);
    assert_eq!(turn3.disposition.member.member_state, "WAITING");

    // Start an in-flight turn and abort the run -> terminates process group and preserves latestSnapshotId.
    fs::write(worktree.join("block_for_abort"), "1\n")?;
    let _ = client
        .post_dag_run_event(
            &auth,
            workspace_id,
            run_id,
            &PostDagRunEventRequest {
                event_id: Uuid::now_v7().to_string(),
                author_member_id: None,
                body: "@worker-1 blocking turn".to_owned(),
            },
        )
        .await?;
    let client_for_dispatch = client.clone();
    let auth_for_dispatch = auth.clone();
    let req_for_abort = make_dispatch_req()?;
    let dispatch_handle = tokio::spawn(async move {
        client_for_dispatch
            .dispatch_dag_run_member_turn(
                &auth_for_dispatch,
                workspace_id,
                run_id,
                worker.member_id,
                &req_for_abort,
            )
            .await
    });

    let wait_deadline = Instant::now() + READY_DEADLINE;
    loop {
        let snap: DagRunInspectionResponse = client
            .get_dag_run_inspection(&auth, workspace_id, run_id)
            .await?;
        if snap
            .members
            .iter()
            .any(|m| m.member_id == worker.member_id && m.member_state == "WORKING")
        {
            break;
        }
        if Instant::now() >= wait_deadline {
            return Err("timed out waiting for worker WORKING before abort".into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }

    let aborted = client.abort_dag_run(&auth, workspace_id, run_id).await?;
    assert_eq!(aborted.state, "ABORTED");
    let _ = dispatch_handle.await;

    let post_abort = client
        .get_dag_run_inspection(&auth, workspace_id, run_id)
        .await?;
    assert_eq!(post_abort.run.state, "ABORTED");
    let aborted_worker = post_abort
        .members
        .iter()
        .find(|m| m.member_id == worker.member_id)
        .ok_or("missing worker after abort")?;
    assert!(aborted_worker.latest_snapshot_id.is_some());

    backend.shutdown().await
}

mod live_east_west_bridge_e2e {
    use std::fs;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use forge_backend::config::BackendConfig;
    use forge_backend::http::{BackendClients, assemble, serve};
    use forge_control::{
        AgentBindingActivateRequest, AgentBindingReserveRequest, AgentOperationsDelegationRequest,
        CoordinatorClaimRequest, ForgeApprovalCoordinator, ForgeControl, ForgeControlClient,
        ForgeControlWorker, ForgeExecutionCoordinator, ResolvedWorkspaceScope,
    };
    use forge_domain::{
        ActivityId, AgentDeclaredRole, AgentDisplayName, AgentInstanceId, AgentSessionId,
        AgentSessionOpenRequestId, AgentTransportKind, AuthenticatedPrincipal, EstablishWorkspace,
        ForgeBackendId, LocationId, LocationRevision, OpenAgentSession, OrchestrationIssuerId,
        RuntimeInstanceId, TimestampMillis, WorkspaceId, WorkspaceRoot,
    };
    use forge_persistence::{
        AgentBindingActivationRequest, AgentBindingReservationRequest,
        AgentOperationsFreezeRequest, GlobalRegistry, WorkspaceStore,
    };
    use forge_workspace::{LocationService, WorkspaceStateLayout};
    use heterarchy_orchestration_backend::{
        CoordinatorAuthority, DagRunHostOptions,
        client::{ClientError, OrchestrationHttpClient, ServiceCode},
        forge_source_config, serve_with_runtime_and_dag_run_options,
        wire::{
            AgentProfileCreateRequest, AgentProfileCreateResponse, ExecutionPreferenceWire,
            WorkspaceQueryScope,
            autonomy_loop::{ExecutionPermissionsWire, ExecutionTimeoutsWire},
            dag_run::{
                AddDagRunMemberRequest, DispatchDagRunTurnRequest, ForgeConvergeDagRunRequest,
                ForgeCreateDagRunRequest, ForgeSettleDagRunRequest, PostDagRunEventRequest,
                RecordDagRunVerdictRequest, SyncAutonomyOutboxRequest,
            },
        },
    };
    use heterarchy_orchestration_operations::{
        DagRunAcceptanceCriterion, DagRunAcceptanceCriterionSource,
        DagRunCriterionObservationInput, DagRunCriterionStatus,
        DeclareDagRunAcceptanceCriteriaCommand, RecordDagRunCriterionObservationsCommand,
    };
    use heterarchy_orchestration_runtime::{
        OrchestrationRuntime,
        access::OperatorPolicy,
        execution_supervisor::{CommandOverride, LocalProcessRunnerConfig},
    };
    use hyper::StatusCode;
    use hyper::header::HeaderValue;
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpStream;
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::{
        FakeSingleNodeBroker, IssuedTokens, READY_DEADLINE, TempDir, TestResult,
        author_identity_wire, reserve_loopback_addr, send_http_raw, start_tokens, wait_for_ready,
    };

    const FORGE_BEARER_SECRET: &str = "live-east-west-forge-bearer-secret";
    const WORKER_WRITE_SCRIPT: &str =
        "printf 'settled from live east-west dag_run\\n' > east_west_settled.txt";

    struct SeededForgeState {
        root: PathBuf,
        workspace_root: PathBuf,
        registry_path: PathBuf,
        scope: ResolvedWorkspaceScope,
        activity_id: ActivityId,
        session_id: AgentSessionId,
        coordinator_agent_id: AgentInstanceId,
        migration_id: Uuid,
    }

    struct RunningForgeServer {
        state: forge_backend::AppState,
        address: SocketAddr,
        backend_id: Uuid,
        worker: ForgeControlWorker,
        lease_worker: ForgeControlWorker,
        execution: ForgeExecutionCoordinator,
        approval: ForgeApprovalCoordinator,
    }

    impl RunningForgeServer {
        async fn shutdown(self) -> TestResult {
            let Self {
                state,
                mut worker,
                mut lease_worker,
                mut execution,
                mut approval,
                ..
            } = self;
            let report = state.shutdown(Duration::from_secs(5)).await;
            assert!(report.is_successful(), "forge drain report: {report:?}");
            let _ = approval.shutdown();
            let _ = execution.shutdown();
            worker.shutdown()?;
            lease_worker.shutdown()?;
            Ok(())
        }
    }

    struct LiveSseCollector {
        kinds: Arc<Mutex<Vec<String>>>,
        notify: Arc<Notify>,
        reader_task: tokio::task::JoinHandle<()>,
    }

    impl Drop for LiveSseCollector {
        fn drop(&mut self) {
            self.reader_task.abort();
        }
    }

    fn now_ts() -> TestResult<TimestampMillis> {
        let ms = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        Ok(TimestampMillis::new(ms)?)
    }

    fn add_ms(base: TimestampMillis, delta: i64) -> TestResult<TimestampMillis> {
        Ok(TimestampMillis::new(
            base.get().checked_add(delta).ok_or("timestamp overflow")?,
        )?)
    }

    #[tokio::test]
    async fn e2e_4_live_forge_and_orchestration_east_west_dag_run_bridge_and_sse_events()
    -> TestResult {
        let scratch = TempDir::create("e2e4-east-west")?;
        let orch_dir = TempDir::create("e2e4-orch")?;
        let broker = FakeSingleNodeBroker::start().await?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let database_url =
            heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let tokens = start_tokens(&database_url)?;
        let runtime_root = orch_dir.path().join("runtime");
        fs::create_dir_all(&runtime_root)?;
        let runtime = Arc::new(
            OrchestrationRuntime::open_with_broker_cluster(
                &runtime_root,
                pg_schema.database_url(),
                broker.cluster_config()?,
            )?
            .with_operator_policy(OperatorPolicy::new(vec![tokens.operator_principal])?),
        );

        let seeded = seed_forge_workspace_and_coordinator(
            &scratch.path().join("forge"),
            tokens.operator_principal,
            runtime.destination_id(),
        )?;
        let forge_server = start_live_forge_server(&seeded, runtime.destination_id()).await?;
        let authority = load_http_coordinator_authority(
            scratch.path(),
            forge_server.address,
            &seeded.scope,
            forge_server.backend_id,
            runtime.destination_id(),
        )?;

        let (orch_addr, orch_cancel, orch_task) = start_live_orchestration_server(
            scratch.path(),
            &tokens,
            Arc::clone(&runtime),
            authority,
        )
        .await?;
        let ws_uuid = seeded.scope.workspace_id().into_uuid();
        let sse = connect_workspace_sse(orch_addr, &tokens.operator_bearer, ws_uuid).await?;

        let flow_res = exercise_live_bridge_lifecycle(orch_addr, &tokens, &seeded, &runtime).await;
        let sse_res = wait_for_expected_sse_kinds(&sse).await;

        orch_cancel.cancel();
        orch_task.await??;
        drop(tokens.token_runtime);
        forge_server.shutdown().await?;

        flow_res?;
        sse_res
    }

    fn seed_forge_workspace_and_coordinator(
        forge_root: &Path,
        principal: AuthenticatedPrincipal,
        destination_id: Uuid,
    ) -> TestResult<SeededForgeState> {
        fs::create_dir_all(forge_root)?;
        let now = now_ts()?;
        let registry_path = forge_root.join("registry.sqlite3");
        let (scope, workspace_root) = create_forge_location_and_workspace(&registry_path, now)?;
        fs::write(workspace_root.join("README.md"), "baseline\n")?;

        let activity_id = ActivityId::from_uuid(Uuid::now_v7());
        let session_id = AgentSessionId::from_uuid(Uuid::now_v7());
        let coordinator_agent_id = AgentInstanceId::from_uuid(Uuid::now_v7());
        let migration_id = Uuid::now_v7();

        let control = ForgeControl::new(GlobalRegistry::open(&registry_path)?);
        let _ = control.bootstrap_activity(
            &scope,
            activity_id,
            RuntimeInstanceId::from_uuid(Uuid::now_v7()),
            now,
            add_ms(now, 600_000)?,
        )?;
        let _ = control.agent_session_open(&OpenAgentSession::new(
            session_id,
            AgentSessionOpenRequestId::from_uuid(Uuid::now_v7()),
            principal,
            add_ms(now, 1)?,
        ))?;

        let layout = WorkspaceStateLayout::inspect_existing(&workspace_root)?
            .ok_or("missing forge workspace layout")?;
        let mut store = WorkspaceStore::open_existing(&layout)?;
        let freeze = store.freeze_agent_operations(&AgentOperationsFreezeRequest::new(
            migration_id,
            destination_id,
            add_ms(now, 5)?,
        )?)?;
        drop(store);

        let (client, mut worker) =
            ForgeControlWorker::start(ForgeControl::new(GlobalRegistry::open(&registry_path)?))?;
        bind_and_claim_coordinator(
            &client,
            &scope,
            (activity_id, coordinator_agent_id, session_id, principal),
            freeze,
            now,
        )?;
        worker.shutdown()?;

        Ok(SeededForgeState {
            root: forge_root.to_path_buf(),
            workspace_root,
            registry_path,
            scope,
            activity_id,
            session_id,
            coordinator_agent_id,
            migration_id,
        })
    }

    fn create_forge_location_and_workspace(
        registry_path: &Path,
        now: TimestampMillis,
    ) -> TestResult<(ResolvedWorkspaceScope, PathBuf)> {
        let location_root = registry_path
            .parent()
            .ok_or("registry parent missing")?
            .join("location");
        let workspace_root = location_root.join("workspace-0");
        fs::create_dir_all(&workspace_root)?;
        let location_id = LocationId::from_uuid(Uuid::now_v7());
        let workspace_id = WorkspaceId::from_uuid(Uuid::now_v7());

        let mut locations = LocationService::new(GlobalRegistry::open(registry_path)?);
        let location =
            locations.register_selected_path(location_id, "e2e4-loc", &location_root, now)?;
        let layout = WorkspaceStateLayout::initialize(&workspace_root)?;
        let establish = EstablishWorkspace::new(
            workspace_id,
            location.id(),
            WorkspaceRoot::from_canonical(layout.workspace_root().to_path_buf())?,
            layout.root_fingerprint()?,
            add_ms(now, 1)?,
        );
        drop(WorkspaceStore::open(&layout, &establish)?);
        drop(locations);

        let control = ForgeControl::new(GlobalRegistry::open(registry_path)?);
        let locator = control
            .workspace_discover(location_id, LocationRevision::INITIAL)?
            .into_iter()
            .find(|entry| entry.display_name() == "workspace-0")
            .ok_or("workspace-0 discovery missing")?
            .locator()
            .clone();
        let scope = control.resolve_workspace(location_id, LocationRevision::INITIAL, &locator)?;
        Ok((scope, workspace_root))
    }

    fn bind_and_claim_coordinator(
        client: &ForgeControlClient,
        scope: &ResolvedWorkspaceScope,
        ids: (
            ActivityId,
            AgentInstanceId,
            AgentSessionId,
            AuthenticatedPrincipal,
        ),
        freeze: forge_persistence::AgentOperationsFreeze,
        now: TimestampMillis,
    ) -> TestResult {
        let (activity_id, agent_id, session_id, principal) = ids;
        let req_id = Uuid::now_v7();
        let reservation = AgentBindingReservationRequest::new(
            req_id,
            activity_id,
            agent_id,
            session_id,
            principal,
            add_ms(now, 10)?,
        )?;
        let _ = client.reserve_agent_binding(AgentBindingReserveRequest {
            scope: scope.clone(),
            freeze: freeze.clone(),
            reservation,
            observed_at: add_ms(now, 11)?,
        })?;
        let delegation = client.delegate_agent_operations(AgentOperationsDelegationRequest {
            scope: scope.clone(),
            freeze,
            manifest_digest: [0xE7; 32],
            observed_at: add_ms(now, 12)?,
        })?;
        let activation = AgentBindingActivationRequest::new(
            req_id,
            [0xE8; 32],
            AgentDisplayName::new("e2e4-coordinator".to_owned())?,
            AgentDeclaredRole::new("coordinator".to_owned())?,
            AgentTransportKind::StreamableHttp,
        )?;
        let _ = client.activate_agent_binding(AgentBindingActivateRequest {
            scope: scope.clone(),
            delegation,
            activation,
            session_id,
            principal,
            observed_at: add_ms(now, 13)?,
        })?;
        let _ = client.activity_coordinator_claim(CoordinatorClaimRequest {
            session_id,
            scope: scope.clone(),
            activity_id,
            agent_id,
            principal,
            observed_at: add_ms(now, 14)?,
        })?;
        Ok(())
    }

    async fn start_live_forge_server(
        seeded: &SeededForgeState,
        destination_id: Uuid,
    ) -> TestResult<RunningForgeServer> {
        let control = ForgeControl::new(GlobalRegistry::open_existing(&seeded.registry_path)?);
        let (client, worker) = ForgeControlWorker::start(control)?;
        let (activity_leases, lease_worker) = ForgeControlWorker::start_activity_lease(
            ForgeControl::new(GlobalRegistry::open_existing(&seeded.registry_path)?),
        )?;
        let execution = ForgeExecutionCoordinator::start(client.clone(), 2)?;
        let approval = ForgeApprovalCoordinator::start(client.clone(), execution.client())?;
        let execution_client = execution.client();
        let approval_client = approval.client();
        let product_cache = seeded.root.join("product-cache");
        let backend_id = Uuid::now_v7();
        let state = assemble(
            BackendConfig::new(
                IpAddr::V4(Ipv4Addr::LOCALHOST),
                0,
                FORGE_BEARER_SECRET,
                ForgeBackendId::from_uuid(backend_id),
                OrchestrationIssuerId::from_uuid(Uuid::now_v7()),
            )?,
            BackendClients {
                control: &client,
                execution: &execution_client,
                approval: &approval_client,
                activity_leases: &activity_leases,
                runtime_instance_id: Uuid::now_v7(),
                product_cache_root: &product_cache,
                destination_id,
            },
        )?;
        let address = serve(state.clone()).await?;
        Ok(RunningForgeServer {
            state,
            address,
            backend_id,
            worker,
            lease_worker,
            execution,
            approval,
        })
    }

    fn load_http_coordinator_authority(
        scratch: &Path,
        forge_address: SocketAddr,
        scope: &ResolvedWorkspaceScope,
        backend_id: Uuid,
        destination_id: Uuid,
    ) -> TestResult<CoordinatorAuthority> {
        let bearer_path = scratch.join("forge-source.bearer");
        fs::write(&bearer_path, format!("{FORGE_BEARER_SECRET}\n"))?;
        fs::set_permissions(&bearer_path, fs::Permissions::from_mode(0o600))?;
        let config_path = scratch.join("forge-source.json");
        let doc = json!({
            "address": forge_address.to_string(),
            "bearer_file": bearer_path,
            "scopes": [{
                "workspace_id": scope.workspace_id().into_uuid(),
                "workspace_revision": scope.workspace_revision().get(),
                "locator": {
                    "location_id": scope.locator().location_id().into_uuid(),
                    "expected_revision": scope.locator().expected_revision().get(),
                    "relative_root": scope.locator().relative_root().to_string_lossy(),
                }
            }],
            "effect_facts": {
                "backend_id": backend_id,
                "destination_id": destination_id,
            }
        });
        fs::write(&config_path, serde_json::to_vec_pretty(&doc)?)?;
        Ok(forge_source_config::load(&config_path)?)
    }

    async fn start_live_orchestration_server(
        scratch: &Path,
        tokens: &IssuedTokens,
        runtime: Arc<OrchestrationRuntime>,
        authority: CoordinatorAuthority,
    ) -> TestResult<(
        SocketAddr,
        CancellationToken,
        tokio::task::JoinHandle<Result<(), heterarchy_orchestration_backend::BackendError>>,
    )> {
        let raw_reveal = tokens
            .operator_bearer
            .strip_prefix("Bearer ")
            .ok_or("expected Bearer prefix")?;
        let worker_bearer = scratch.join("orch-worker.token");
        fs::write(&worker_bearer, format!("{raw_reveal}\n"))?;
        fs::set_permissions(&worker_bearer, fs::Permissions::from_mode(0o600))?;
        let runner_cfg = LocalProcessRunnerConfig::new()
            .with_command_override(CommandOverride::new("/bin/sh", ["-c", WORKER_WRITE_SCRIPT]));
        let dag_run_options = DagRunHostOptions::default()
            .with_worker_bearer_file(worker_bearer.canonicalize()?)
            .with_process_runner_config(runner_cfg);

        let address = reserve_loopback_addr()?;
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(serve_with_runtime_and_dag_run_options(
            runtime,
            address,
            tokens.token_runtime.client(),
            Some(authority),
            dag_run_options,
            cancellation.clone(),
        ));
        wait_for_ready(address).await?;
        Ok((address, cancellation, task))
    }

    async fn connect_workspace_sse(
        address: SocketAddr,
        bearer: &str,
        workspace_id: Uuid,
    ) -> TestResult<LiveSseCollector> {
        let stream = TcpStream::connect(address).await?;
        let (read_half, mut write_half) = stream.into_split();
        let req = format!(
            "GET /v1/workspaces/{workspace_id}/events HTTP/1.1\r\nHost: {address}\r\nAuthorization: {bearer}\r\nAccept: text/event-stream\r\n\r\n"
        );
        write_half.write_all(req.as_bytes()).await?;
        write_half.flush().await?;

        let mut reader = BufReader::new(read_half);
        let mut status_line = String::new();
        reader.read_line(&mut status_line).await?;
        assert!(status_line.starts_with("HTTP/1.1 200"));
        loop {
            let mut hdr = String::new();
            reader.read_line(&mut hdr).await?;
            if hdr == "\r\n" || hdr.is_empty() {
                break;
            }
        }

        let kinds = Arc::new(Mutex::new(Vec::new()));
        let notify = Arc::new(Notify::new());
        let kinds_clone = Arc::clone(&kinds);
        let notify_clone = Arc::clone(&notify);
        let reader_task = tokio::spawn(async move {
            let _keep_write = write_half;
            let mut line = String::new();
            loop {
                line.clear();
                let Ok(n) = reader.read_line(&mut line).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                if let Some(json_str) = line.trim_end().strip_prefix("data:")
                    && let Ok(val) = serde_json::from_str::<Value>(json_str.trim())
                    && let Some(kind) = val.get("kind").and_then(Value::as_str)
                    && let Ok(mut guard) = kinds_clone.lock()
                {
                    guard.push(kind.to_owned());
                    drop(guard);
                    notify_clone.notify_waiters();
                }
            }
        });
        Ok(LiveSseCollector {
            kinds,
            notify,
            reader_task,
        })
    }

    async fn exercise_live_bridge_lifecycle(
        orch_addr: SocketAddr,
        tokens: &IssuedTokens,
        seeded: &SeededForgeState,
        runtime: &OrchestrationRuntime,
    ) -> TestResult {
        let profile_id = create_active_worker_profile(orch_addr, &tokens.operator_bearer).await?;
        let client = OrchestrationHttpClient::new(orch_addr, Duration::from_secs(10))?;
        let auth = HeaderValue::from_str(&tokens.operator_bearer)?;
        let ws = seeded.scope.workspace_id().into_uuid();

        let (run_id, worker_id, verifier_id) =
            seed_dag_run_roster(&client, &auth, ws, profile_id, seeded).await?;
        dispatch_and_verify_auto_capture(&client, &auth, ws, run_id, worker_id, seeded).await?;

        let converged = client
            .forge_converge_dag_run(
                &auth,
                ws,
                run_id,
                &ForgeConvergeDagRunRequest {
                    request_id: Uuid::now_v7().to_string(),
                    session_id: seeded.session_id.into_uuid().to_string(),
                    candidate_member_ids: Vec::new(),
                    stage_candidate_only: true,
                },
            )
            .await?;
        assert_eq!(converged.run.state, "CANDIDATE_READY");
        assert_eq!(
            converged.changed_files,
            vec!["east_west_settled.txt".to_owned()]
        );
        let diff_hex = converged
            .run
            .converged_diff_digest_hex
            .ok_or("missing converged_diff_digest_hex")?;

        verify_settle_gating_and_finalize(
            &client,
            &auth,
            ws,
            run_id,
            verifier_id,
            &diff_hex,
            seeded,
            runtime,
        )
        .await
    }

    async fn create_active_worker_profile(orch_addr: SocketAddr, bearer: &str) -> TestResult<Uuid> {
        let encoded = serde_json::to_vec(&AgentProfileCreateRequest {
            request_id: Uuid::now_v7().to_string(),
            stable_name: "e2e4-bridge-worker".to_owned(),
            display_name: "E2E4 Bridge Worker".to_owned(),
            preferred_model: Some("gpt-6-astra".to_owned()),
            preferred_reasoning: Some("high".to_owned()),
            persona_skill_id: None,
            base_capabilities: vec!["rust".to_owned()],
            execution_preference: Some(ExecutionPreferenceWire {
                cli_engine: "codex".to_owned(),
                preferred_model: "gpt-6-astra".to_owned(),
                preferred_reasoning: Some("high".to_owned()),
                capabilities: vec!["rust".to_owned()],
                role_prompt_digest_hex: None,
            }),
        })?;
        let (status, bytes) = send_http_raw(
            orch_addr,
            "POST",
            "/internal/v1/agent-profiles",
            Some(bearer),
            &encoded,
        )
        .await?;
        assert_eq!(status, StatusCode::CREATED);
        let created: AgentProfileCreateResponse = serde_json::from_slice(&bytes)?;
        Ok(created.profile.profile_id)
    }

    async fn seed_dag_run_roster(
        client: &OrchestrationHttpClient,
        auth: &HeaderValue,
        ws: Uuid,
        profile_id: Uuid,
        seeded: &SeededForgeState,
    ) -> TestResult<(Uuid, Uuid, Uuid)> {
        let coord_member_id = Uuid::now_v7();
        let created = client
            .create_dag_run_from_forge(
                auth,
                ws,
                &ForgeCreateDagRunRequest {
                    request_id: Uuid::now_v7().to_string(),
                    title: "E2E 4 Live East-West DAG Run".to_owned(),
                    max_members: 12,
                    max_spawn_depth: 4,
                    max_total_turns: 128,
                    required_verifier_quorum: 1,
                    scope: WorkspaceQueryScope {
                        workspace_id: ws,
                        location_id: seeded.scope.locator().location_id().into_uuid(),
                        location_revision: seeded.scope.locator().expected_revision().get(),
                        workspace_revision: seeded.scope.workspace_revision().get(),
                        locator: seeded.scope.locator().encode(),
                    },
                    forge_session_id: seeded.session_id.into_uuid().to_string(),
                    baseline_member_id: coord_member_id.to_string(),
                    excluded_models: Vec::new(),
                    staffing_policy: None,
                },
            )
            .await?;
        let run_id = created.run.dag_run_id;

        let mut coord_ident = author_identity_wire(0xD1);
        coord_ident.profile_id = profile_id.to_string();
        let coord = client
            .add_dag_run_member(
                auth,
                ws,
                run_id,
                &AddDagRunMemberRequest {
                    member_id: coord_member_id.to_string(),
                    roster_name: "e2e4-coord".to_owned(),
                    role_kind: "COORDINATOR".to_owned(),
                    parent_member_id: None,
                    workspace_mode: "INHERIT".to_owned(),
                    worktree_path: None,
                    identity: coord_ident,
                },
            )
            .await?;

        let mut worker_ident = author_identity_wire(0xD2);
        worker_ident.profile_id = profile_id.to_string();
        let worker = client
            .add_dag_run_member(
                auth,
                ws,
                run_id,
                &AddDagRunMemberRequest {
                    member_id: Uuid::now_v7().to_string(),
                    roster_name: "e2e4-worker".to_owned(),
                    role_kind: "WORKER".to_owned(),
                    parent_member_id: Some(coord.member_id.to_string()),
                    workspace_mode: "SHARE".to_owned(),
                    worktree_path: None,
                    identity: worker_ident,
                },
            )
            .await?;

        let verifier = client
            .add_dag_run_member(
                auth,
                ws,
                run_id,
                &AddDagRunMemberRequest {
                    member_id: Uuid::now_v7().to_string(),
                    roster_name: "e2e4-verifier".to_owned(),
                    role_kind: "VERIFIER".to_owned(),
                    parent_member_id: None,
                    workspace_mode: "INHERIT".to_owned(),
                    worktree_path: None,
                    identity: author_identity_wire(0xD3),
                },
            )
            .await?;

        Ok((run_id, worker.member_id, verifier.member_id))
    }

    async fn dispatch_and_verify_auto_capture(
        client: &OrchestrationHttpClient,
        auth: &HeaderValue,
        ws: Uuid,
        run_id: Uuid,
        worker_id: Uuid,
        seeded: &SeededForgeState,
    ) -> TestResult {
        let wake = client
            .post_dag_run_event(
                auth,
                ws,
                run_id,
                &PostDagRunEventRequest {
                    event_id: Uuid::now_v7().to_string(),
                    author_member_id: None,
                    body: "@e2e4-worker produce settled artifact".to_owned(),
                },
            )
            .await?;
        assert_eq!(wake.woken_member_ids, vec![worker_id]);

        let now_ms = now_ts()?.get();
        let dispatched = client
            .dispatch_dag_run_member_turn(
                auth,
                ws,
                run_id,
                worker_id,
                &DispatchDagRunTurnRequest {
                    snapshot_request_id: Uuid::now_v7().to_string(),
                    snapshot_id: Uuid::now_v7().to_string(),
                    activity_id: seeded.activity_id.into_uuid().to_string(),
                    default_worktree_path: String::new(),
                    lease_id: Uuid::now_v7().to_string(),
                    lease_revision: 1,
                    lease_expires_at_ms: now_ms + 300_000,
                    mcp_grant: None,
                    permissions: ExecutionPermissionsWire {
                        allow_workspace_write: true,
                        allow_local_shell: true,
                        allow_network: false,
                    },
                    timeouts: ExecutionTimeoutsWire {
                        startup_timeout_ms: 5_000,
                        execution_timeout_ms: 15_000,
                        termination_grace_ms: 2_000,
                    },
                    dispatched_at_ms: Some(now_ms),
                    clean_exit_output_commit_oid: None,
                    clean_exit_output_tree_blake3_hex: None,
                    forge_session_id: Some(seeded.session_id.into_uuid().to_string()),
                    allow_subagents: false,
                },
            )
            .await?;
        assert_eq!(dispatched.supervision.exit_code, Some(0));
        assert_eq!(dispatched.disposition.kind, "COMPLETED");
        assert!(
            dispatched
                .disposition
                .member
                .last_output_commit_oid
                .is_some()
        );
        assert!(
            dispatched
                .disposition
                .member
                .last_output_tree_blake3_hex
                .is_some()
        );
        assert!(!seeded.workspace_root.join("east_west_settled.txt").exists());
        Ok(())
    }

    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    async fn verify_settle_gating_and_finalize(
        client: &OrchestrationHttpClient,
        auth: &HeaderValue,
        ws: Uuid,
        run_id: Uuid,
        verifier_id: Uuid,
        diff_hex: &str,
        seeded: &SeededForgeState,
        runtime: &OrchestrationRuntime,
    ) -> TestResult {
        let premature = client
            .forge_settle_dag_run(
                auth,
                ws,
                run_id,
                &ForgeSettleDagRunRequest {
                    request_id: Uuid::now_v7().to_string(),
                    session_id: seeded.session_id.into_uuid().to_string(),
                    activity_id: Some(seeded.activity_id.into_uuid().to_string()),
                    coordinator_agent_id: seeded.coordinator_agent_id.into_uuid().to_string(),
                    outbox_migration_id: Some(seeded.migration_id.to_string()),
                    outbox_after_sequence: Some(0),
                    purge_ephemeral: true,
                },
            )
            .await;
        assert_eq!(
            premature,
            Err(ClientError::Rejected {
                status: 409,
                code: ServiceCode::Conflict,
            })
        );
        assert!(!seeded.workspace_root.join("east_west_settled.txt").exists());

        let verdict = client
            .record_dag_run_verdict(
                auth,
                ws,
                run_id,
                &RecordDagRunVerdictRequest {
                    request_id: Uuid::now_v7().to_string(),
                    panel_id: None,
                    verifier_member_id: verifier_id.to_string(),
                    outcome: "ACCEPTED".to_owned(),
                    reviewed_diff_digest_hex: diff_hex.to_owned(),
                    rationale: "verified converged diff".to_owned(),
                },
            )
            .await?;
        assert_eq!(verdict.outcome, "ACCEPTED");

        assert_unobserved_criterion_refuses_forge_settle_before_forge(
            client,
            auth,
            ws,
            run_id,
            verifier_id,
            seeded,
            runtime,
        )
        .await?;

        let settled = client
            .forge_settle_dag_run(
                auth,
                ws,
                run_id,
                &ForgeSettleDagRunRequest {
                    request_id: Uuid::now_v7().to_string(),
                    session_id: seeded.session_id.into_uuid().to_string(),
                    activity_id: Some(seeded.activity_id.into_uuid().to_string()),
                    coordinator_agent_id: seeded.coordinator_agent_id.into_uuid().to_string(),
                    outbox_migration_id: Some(seeded.migration_id.to_string()),
                    outbox_after_sequence: Some(0),
                    purge_ephemeral: true,
                },
            )
            .await?;
        assert_eq!(settled.run.state, "SETTLED");
        assert!(settled.settled_file_count >= 1);
        assert!(settled.purged_ephemeral);
        assert_eq!(settled.outbox_sequence, Some(1));
        let sync_receipt = settled.outbox_sync.ok_or("missing outbox_sync receipt")?;
        assert_eq!(sync_receipt.applied_count, 1);
        assert_eq!(sync_receipt.dag_run_settled_count, 1);
        assert_eq!(sync_receipt.last_sequence, 1);

        let disk_content = fs::read_to_string(seeded.workspace_root.join("east_west_settled.txt"))?;
        assert_eq!(disk_content, "settled from live east-west dag_run\n");

        let replay_sync = client
            .sync_autonomy_outbox(
                auth,
                ws,
                &SyncAutonomyOutboxRequest {
                    migration_id: seeded.migration_id.to_string(),
                    after_sequence: 0,
                    limit: Some(16),
                },
            )
            .await?;
        assert_eq!(replay_sync.applied_count, 0);
        assert_eq!(replay_sync.dag_settled_count, 0);
        assert_eq!(replay_sync.dag_run_settled_count, 0);
        assert_eq!(replay_sync.last_sequence, 1);

        let mismatched_settle = client
            .forge_settle_dag_run(
                auth,
                ws,
                run_id,
                &ForgeSettleDagRunRequest {
                    request_id: Uuid::now_v7().to_string(),
                    session_id: seeded.session_id.into_uuid().to_string(),
                    activity_id: Some(seeded.activity_id.into_uuid().to_string()),
                    coordinator_agent_id: seeded.coordinator_agent_id.into_uuid().to_string(),
                    outbox_migration_id: None,
                    outbox_after_sequence: None,
                    purge_ephemeral: false,
                },
            )
            .await;
        assert_eq!(
            mismatched_settle,
            Err(ClientError::Rejected {
                status: 409,
                code: ServiceCode::Conflict,
            })
        );
        Ok(())
    }

    /// With the verifier quorum met, a declared criterion not yet observed as MET must refuse
    /// forge-settle before Forge settles anything: Forge settlement is irreversible, and the
    /// Orchestration settle gate would otherwise refuse only after it.
    async fn assert_unobserved_criterion_refuses_forge_settle_before_forge(
        client: &OrchestrationHttpClient,
        auth: &HeaderValue,
        ws: Uuid,
        run_id: Uuid,
        verifier_id: Uuid,
        seeded: &SeededForgeState,
        runtime: &OrchestrationRuntime,
    ) -> TestResult {
        let workspace_id = seeded.scope.workspace_id();
        let declared = runtime.declare_dag_run_acceptance_criteria(
            &DeclareDagRunAcceptanceCriteriaCommand {
                workspace_id,
                dag_run_id: run_id,
                source: DagRunAcceptanceCriterionSource::Request,
                criteria: vec![DagRunAcceptanceCriterion::try_new(
                    "settled-file",
                    "east_west_settled.txt holds the worker output",
                )?],
                declared_at_ms: now_ts()?.get(),
            },
        )??;
        assert!(declared.applied());

        let refused = client
            .forge_settle_dag_run(
                auth,
                ws,
                run_id,
                &ForgeSettleDagRunRequest {
                    request_id: Uuid::now_v7().to_string(),
                    session_id: seeded.session_id.into_uuid().to_string(),
                    activity_id: Some(seeded.activity_id.into_uuid().to_string()),
                    coordinator_agent_id: seeded.coordinator_agent_id.into_uuid().to_string(),
                    outbox_migration_id: Some(seeded.migration_id.to_string()),
                    outbox_after_sequence: Some(0),
                    purge_ephemeral: true,
                },
            )
            .await;
        assert_eq!(
            refused,
            Err(ClientError::Rejected {
                status: 409,
                code: ServiceCode::Conflict,
            })
        );
        assert!(
            !seeded.workspace_root.join("east_west_settled.txt").exists(),
            "Forge must not settle while an acceptance criterion is unobserved"
        );
        let inspection = client.get_dag_run_inspection(auth, ws, run_id).await?;
        assert_eq!(inspection.run.state, "CANDIDATE_READY");

        runtime.record_dag_run_criterion_observations(
            &RecordDagRunCriterionObservationsCommand {
                workspace_id,
                dag_run_id: run_id,
                attempt_token: "a1b2c3".to_owned(),
                observations: vec![DagRunCriterionObservationInput {
                    criterion_id: "settled-file".to_owned(),
                    verifier_member_id: verifier_id,
                    status: DagRunCriterionStatus::Met,
                    evidence: "read east_west_settled.txt in the converged candidate".to_owned(),
                }],
                recorded_at_ms: now_ts()?.get(),
            },
        )??;
        Ok(())
    }

    async fn wait_for_expected_sse_kinds(sse: &LiveSseCollector) -> TestResult {
        let required = [
            "dag_run_changed",
            "dag_run_member_state_changed",
            "dag_run_event_posted",
            "dag_run_verdict_recorded",
            "settlement_projected",
        ];
        let deadline = Instant::now() + READY_DEADLINE;
        loop {
            let observed = sse.kinds.lock().map_err(|_| "sse kinds poisoned")?.clone();
            if required
                .iter()
                .all(|expected| observed.iter().any(|k| k == expected))
            {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(format!(
                    "timed out waiting for SSE kinds {required:?}, observed: {observed:?}"
                )
                .into());
            }
            let _ = tokio::time::timeout(deadline - now, sse.notify.notified()).await;
        }
    }
}
