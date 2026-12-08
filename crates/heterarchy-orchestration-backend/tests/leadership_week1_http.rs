//! Focused HTTP boundary contract test for the Week-1 Leadership surface:
//! - Legacy unscoped `POST .../leadership/ballots` is unmounted (`404` or `405`).
//! - `POST .../leadership/recalls/start` and `/reviews` fail closed by default
//!   (`409 Conflict`, `"leadership recall runtime disabled"`, `INV-R5`).
//! - `POST .../leadership/failover` and `/vacate` reject non-operator session
//!   bearers with `403 Forbidden` (`INV-OP4`), forbid `Active -> Vacant`
//!   shortcuts (`409 Conflict`), and under an operator bearer transition
//!   `Active -> FailoverRequired -> Vacant` (`INV-OP1`..`INV-OP3`) while
//!   emitting `RealtimeEventKind::LeadershipChanged` over workspace SSE.

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use forge_control::{ResolvedWorkspaceScope, WorkspaceLocator};
use forge_domain::{
    AuthenticatedPrincipal, DirectTokenId, LocationId, LocationRevision, TimestampMillis,
    WorkspaceId, WorkspaceRevision,
};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenIssueRequest, McpTokenLabel, McpTokenRuntime, McpTokenService,
    McpTokenWorker,
};
use heterarchy_orchestration_backend::forge_commands::ForgeCommandHttpClient;
use heterarchy_orchestration_backend::forge_source::ForgeSourceHttpClient;
use heterarchy_orchestration_backend::wire::WorkspaceQueryScope;
use heterarchy_orchestration_backend::wire::leadership::LeadershipViewResponse;
use heterarchy_orchestration_backend::wire::leadership_lifecycle::{
    LeadershipStateWire, OperatorLeadershipMutationResponse, OperatorLeadershipScopeRequest,
};
use heterarchy_orchestration_backend::wire::leadership_recalls::{
    LeadershipRecallStartRequest, LeadershipRecallTargetWire,
};
use heterarchy_orchestration_backend::{BackendError, CoordinatorAuthority, serve_with_runtime};
use heterarchy_orchestration_operations::BrokerClusterConfig;
use heterarchy_orchestration_operations::pg_db::{Connection, params};
use heterarchy_orchestration_runtime::OrchestrationRuntime;
use heterarchy_orchestration_runtime::access::OperatorPolicy;
use heterarchy_orchestration_runtime::leadership::member_agent_id;
use hyper::StatusCode;
use serde::Serialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type SessionOwners = Mutex<BTreeMap<String, (u64, String)>>;

const READY_DEADLINE: Duration = Duration::from_secs(5);
const SSE_DEADLINE: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(25);
const FORGE_TIMEOUT: Duration = Duration::from_secs(2);
const FORGE_SECRET: &str = "leadership-week1-forge-secret";
const TOKEN_PEPPER: [u8; 32] = [0x6B; 32];

struct TempDir(PathBuf);

impl TempDir {
    fn create(label: &str) -> TestResult<Self> {
        let raw =
            std::env::temp_dir().join(format!("{label}-{}-{}", std::process::id(), Uuid::now_v7()));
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

struct FakeForgeHttpStub {
    address: SocketAddr,
    accept_task: JoinHandle<()>,
}

impl FakeForgeHttpStub {
    async fn start(
        workspace_id: Uuid,
        workspace_revision: i64,
        activity_id: Uuid,
    ) -> TestResult<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let _ = handle_forge_stub_connection(
                        &mut socket,
                        workspace_id,
                        workspace_revision,
                        activity_id,
                    )
                    .await;
                });
            }
        });
        Ok(Self {
            address,
            accept_task,
        })
    }
}

impl Drop for FakeForgeHttpStub {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

async fn handle_forge_stub_connection(
    socket: &mut TcpStream,
    workspace_id: Uuid,
    workspace_revision: i64,
    activity_id: Uuid,
) -> Result<(), std::io::Error> {
    let Some((path, body)) = read_http_request(socket).await? else {
        return Ok(());
    };
    let (status, reason, payload) = match path.rsplit('/').next() {
        Some("workspace.resolve") => (
            200_u16,
            "OK",
            json!({
                "forge_api": body["forge_api"],
                "request_id": body["request_id"],
                "ok": true,
                "result": {
                    "workspace_id": workspace_id,
                    "workspace_revision": workspace_revision,
                },
            }),
        ),
        Some("activity.get") => (
            200_u16,
            "OK",
            json!({
                "forge_api": body["forge_api"],
                "request_id": body["request_id"],
                "ok": true,
                "result": {
                    "scope": body["payload"]["scope"],
                    "activity_id": activity_id,
                    "found": true,
                    "activity": {
                        "activity_id": activity_id,
                        "workspace_id": workspace_id,
                        "state": "open",
                        "revision": 1,
                        "created_at_ms": 1_000,
                        "updated_at_ms": 1_000,
                        "lease_owner_id": null,
                        "lease_until_ms": null,
                        "lease_revision": 1,
                    },
                    "retry_authorized": false,
                    "request_equivalence_proven": false,
                },
            }),
        ),
        _ => (
            503_u16,
            "Service Unavailable",
            json!({
                "forge_api": body["forge_api"],
                "request_id": body["request_id"],
                "ok": false,
                "error": {
                    "code": "SOURCE_UNAVAILABLE",
                    "message": "unsupported stub command",
                    "category": "scope",
                    "retryable": true,
                    "recovery_action": "retry_later",
                    "recovery_hint": "",
                    "readback": null,
                },
            }),
        ),
    };
    let encoded = payload.to_string();
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{encoded}",
        encoded.len()
    );
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await
}

async fn read_http_request(
    socket: &mut TcpStream,
) -> Result<Option<(String, Value)>, std::io::Error> {
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 1024];
    let (header_end, body_start, content_len) = loop {
        let count = socket.read(&mut chunk).await?;
        if count == 0 {
            return Ok(None);
        }
        bytes.extend_from_slice(&chunk[..count]);
        if bytes.len() > 128 * 1024 {
            return Ok(None);
        }
        if let Some(pos) = find_double_crlf(&bytes) {
            let headers = String::from_utf8_lossy(&bytes[..pos]);
            let length = parse_content_length(&headers);
            let start = pos + 4;
            if bytes.len() >= start + length {
                break (pos, start, length);
            }
        }
    };
    let header_text = String::from_utf8_lossy(&bytes[..header_end]);
    let Some(path) = header_text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .map(str::to_owned)
    else {
        return Ok(None);
    };
    let body = serde_json::from_slice(&bytes[body_start..body_start + content_len])
        .unwrap_or_else(|_| json!({}));
    Ok(Some((path, body)))
}

fn find_double_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_content_length(headers: &str) -> usize {
    headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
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
    let content_headers = if body.is_empty() {
        String::new()
    } else {
        format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            body.len()
        )
    };
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_header}{content_headers}Connection: close\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await?;
    if !body.is_empty() {
        socket.write_all(body).await?;
    }
    let mut raw = Vec::new();
    socket.read_to_end(&mut raw).await?;
    let header_end = find_double_crlf(&raw).ok_or("missing HTTP header terminator")?;
    let header_text = std::str::from_utf8(&raw[..header_end])?;
    let status_code: u16 = header_text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or("missing HTTP status code")?
        .parse()?;
    let status = StatusCode::from_u16(status_code)?;
    Ok((status, raw[header_end + 4..].to_vec()))
}

async fn post_json<B: Serialize>(
    address: SocketAddr,
    path: &str,
    bearer: &str,
    body: &B,
) -> TestResult<(StatusCode, Vec<u8>)> {
    let encoded = serde_json::to_vec(body)?;
    send_http_raw(address, "POST", path, Some(bearer), &encoded).await
}

async fn wait_for_ready(address: SocketAddr) -> TestResult {
    let deadline = Instant::now() + READY_DEADLINE;
    loop {
        if let Ok((StatusCode::OK, body)) = send_http_raw(address, "GET", "/ready", None, b"").await
            && let Ok(payload) = serde_json::from_slice::<Value>(&body)
            && payload.get("status").and_then(Value::as_str) == Some("ready")
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for /ready on {address}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn open_workspace_sse(
    address: SocketAddr,
    workspace_id: Uuid,
    bearer: &str,
) -> TestResult<BufReader<TcpStream>> {
    let mut stream = TcpStream::connect(address).await?;
    let request = format!(
        "GET /v1/workspaces/{workspace_id}/events HTTP/1.1\r\n\
         Host: {address}\r\n\
         Authorization: {bearer}\r\n\
         Accept: text/event-stream\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).await?;
    if !status_line.contains("200") {
        return Err(format!("expected 200 SSE status, got: {status_line}").into());
    }
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await?;
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
    }
    Ok(reader)
}

async fn next_leadership_changed_event(
    reader: &mut BufReader<TcpStream>,
    expected_workspace_id: Uuid,
    expected_revision: u64,
) -> TestResult<Value> {
    let deadline = Instant::now() + SSE_DEADLINE;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!(
                "timed out waiting for leadership_changed revision={expected_revision}"
            )
            .into());
        }
        let mut line = String::new();
        let read_bytes = tokio::time::timeout(remaining, reader.read_line(&mut line)).await??;
        if read_bytes == 0 {
            return Err("workspace SSE stream closed unexpectedly".into());
        }
        let Some(payload) = line.trim().strip_prefix("data:") else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(payload.trim()) else {
            continue;
        };
        if value.get("kind").and_then(Value::as_str) == Some("leadership_changed")
            && value.get("workspaceId").and_then(Value::as_str)
                == Some(expected_workspace_id.to_string().as_str())
            && value.get("resourceRevision").and_then(Value::as_u64) == Some(expected_revision)
        {
            return Ok(value);
        }
    }
}

fn seed_active_leadership_and_ready_member(
    database_url: &str,
    workspace_id: Uuid,
    activity_id: Uuid,
    leader_participant_id: Uuid,
    member_participant_id: Uuid,
    member_session_id: Uuid,
) -> TestResult {
    let conn = Connection::open_postgres(database_url)?;
    conn.execute(
        "INSERT INTO ops_imports(migration_id,workspace_id,destination_id,source_revision,phase,next_cursor,page_count,record_count,import_digest,verified_pages,verify_digest) \
         SELECT ?1,?2,destination_id,1,2,NULL,5,0,?3,5,?3 FROM ops_catalog_identity WHERE singleton=1",
        params![
            Uuid::now_v7().as_bytes(),
            workspace_id.as_bytes(),
            [0_u8; 32].as_slice(),
        ],
    )?;

    let leader_session_id = Uuid::now_v7();
    let leader_profile_id = Uuid::now_v7();
    let leader_participation_id = Uuid::now_v7();
    let leader_agent_id = member_agent_id(workspace_id, activity_id, leader_session_id);
    insert_ready_participant(
        &conn,
        workspace_id,
        activity_id,
        leader_participant_id,
        leader_session_id,
        leader_profile_id,
        leader_participation_id,
        leader_agent_id.into_uuid(),
        "incumbent-leader",
    )?;

    let member_profile_id = Uuid::now_v7();
    let member_participation_id = Uuid::now_v7();
    let member_agent = member_agent_id(workspace_id, activity_id, member_session_id);
    insert_ready_participant(
        &conn,
        workspace_id,
        activity_id,
        member_participant_id,
        member_session_id,
        member_profile_id,
        member_participation_id,
        member_agent.into_uuid(),
        "ready-challenger",
    )?;

    conn.execute(
        "INSERT INTO ops_leadership(workspace_id,scope_kind,activity_id,team_id,state,leader_participant_id,leadership_revision,stabilization_until_ms,current_election_id,updated_at_ms) \
         VALUES(?1,0,NULL,NULL,'ACTIVE',?2,1,NULL,NULL,1000)",
        params![workspace_id.as_bytes(), leader_participant_id.as_bytes()],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn insert_ready_participant(
    conn: &Connection,
    workspace_id: Uuid,
    activity_id: Uuid,
    participant_id: Uuid,
    session_id: Uuid,
    profile_id: Uuid,
    participation_id: Uuid,
    agent_id: Uuid,
    display_name: &str,
) -> TestResult {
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
            agent_id.as_bytes(),
            Uuid::now_v7().as_bytes(),
        ],
    )?;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn week1_leadership_http_boundaries_enforce_inv_r5_and_operator_failover_vacate() -> TestResult
{
    let workspace_id = Uuid::now_v7();
    let location_id = Uuid::now_v7();
    let activity_id = Uuid::now_v7();
    let leader_participant_id = Uuid::now_v7();
    let member_participant_id = Uuid::now_v7();
    let workspace_revision = 1_i64;
    let location_revision = 1_i64;

    let dir = TempDir::create("leadership-week1-http")?;
    let runtime_root = dir.path().join("runtime");
    fs::create_dir_all(&runtime_root)?;

    let broker = FakeSingleNodeBroker::start().await?;
    let forge_stub =
        FakeForgeHttpStub::start(workspace_id, workspace_revision, activity_id).await?;
    let pg_schema = heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
    let database_url =
        heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
    let catalog = McpTokenCatalog::open(&database_url)?;
    let (token_client, token_worker) =
        McpTokenWorker::start(McpTokenService::new(TOKEN_PEPPER, catalog))?;

    let operator_issued = token_client.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("leadership-week1-operator".to_owned())?,
        TimestampMillis::new(1)?,
    ))?;
    let operator_bearer = format!("Bearer {}", operator_issued.reveal().as_str());
    let operator_principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        operator_issued.metadata().id().into_uuid(),
    ));

    let member_issued = token_client.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("leadership-week1-member".to_owned())?,
        TimestampMillis::new(2)?,
    ))?;
    let member_bearer = format!("Bearer {}", member_issued.reveal().as_str());
    let member_principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        member_issued.metadata().id().into_uuid(),
    ));

    let token_runtime = McpTokenRuntime::from_parts(token_client, token_worker);
    let runtime = OrchestrationRuntime::open_with_broker_cluster(
        &runtime_root,
        pg_schema.database_url(),
        broker.cluster_config()?,
    )?
    .with_operator_policy(OperatorPolicy::new(vec![operator_principal])?);

    let member_session_id = runtime
        .open_session(Uuid::now_v7(), member_principal, 1_000)?
        .session
        .session_id;
    seed_active_leadership_and_ready_member(
        runtime.database_url(),
        workspace_id,
        activity_id,
        leader_participant_id,
        member_participant_id,
        member_session_id,
    )?;

    let locator = WorkspaceLocator::new(
        LocationId::from_uuid(location_id),
        LocationRevision::new(location_revision)?,
        Path::new("."),
    )?;
    let query_scope = WorkspaceQueryScope {
        workspace_id,
        location_id,
        location_revision,
        workspace_revision,
        locator: locator.encode(),
    };
    let resolved_scope = ResolvedWorkspaceScope::from_observation(
        WorkspaceId::from_uuid(workspace_id),
        WorkspaceRevision::new(workspace_revision)?,
        locator,
    );
    let cmd_client = ForgeCommandHttpClient::new(forge_stub.address, FORGE_SECRET, FORGE_TIMEOUT)?;
    let coordinator_authority = CoordinatorAuthority::from_http(
        ForgeSourceHttpClient::new(cmd_client),
        vec![resolved_scope],
    )?;

    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let address = listener.local_addr()?;
    drop(listener);
    let cancellation = CancellationToken::new();
    let server: JoinHandle<Result<(), BackendError>> = tokio::spawn(serve_with_runtime(
        Arc::new(runtime),
        address,
        token_runtime.client(),
        Some(coordinator_authority),
        cancellation.clone(),
    ));

    let outcome: TestResult = async {
        wait_for_ready(address).await?;

        // 1. Legacy unscoped POST .../leadership/ballots must be unmounted (404 or 405).
        let (legacy_status, _) = post_json(
            address,
            &format!("/internal/v1/workspaces/{workspace_id}/leadership/ballots"),
            &operator_bearer,
            &json!({}),
        )
        .await?;
        assert!(
            matches!(
                legacy_status,
                StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
            ),
            "expected legacy /leadership/ballots to be unmounted (404/405), got {legacy_status}"
        );

        // 2. INV-R5: recall start routes fail closed by default (409 Conflict + exact message).
        for path in [
            format!("/internal/v1/workspaces/{workspace_id}/leadership/recalls/start"),
            format!("/internal/v1/workspaces/{workspace_id}/leadership/reviews"),
        ] {
            let recall_req = LeadershipRecallStartRequest {
                scope: query_scope.clone(),
                activity_id,
                session_id: member_session_id,
                target: LeadershipRecallTargetWire::Workspace,
                team_id: None,
                expected_leadership_revision: 1,
                request_id: Uuid::now_v7(),
                reason: "verify INV-R5 default fail-closed recall runtime gate".to_owned(),
            };
            let (status, body) = post_json(address, &path, &member_bearer, &recall_req).await?;
            assert_eq!(status, StatusCode::CONFLICT, "path={path}");
            let error: Value = serde_json::from_slice(&body)?;
            assert_eq!(error["code"], "ORCHESTRATION_CONFLICT", "{error}");
            assert_eq!(
                error["message"], "leadership recall runtime disabled",
                "{error}"
            );
            assert_eq!(error["retryable"], false, "{error}");
        }

        // 3. INV-OP4: non-operator bearer tokens are rejected with 403 Forbidden on /failover & /vacate.
        let non_op_req = OperatorLeadershipScopeRequest {
            scope: Some(query_scope.clone()),
            activity_id: None,
            team_id: None,
            expected_leadership_revision: 1,
        };
        for path in [
            format!("/internal/v1/workspaces/{workspace_id}/leadership/failover"),
            format!("/internal/v1/workspaces/{workspace_id}/leadership/vacate"),
        ] {
            let (status, body) = post_json(address, &path, &member_bearer, &non_op_req).await?;
            assert_eq!(status, StatusCode::FORBIDDEN, "path={path}");
            let error: Value = serde_json::from_slice(&body)?;
            assert_eq!(error["code"], "FORBIDDEN", "{error}");
        }

        // Subscribe to workspace SSE before operator transitions so zero LeadershipChanged events are missed.
        let mut sse_reader = open_workspace_sse(address, workspace_id, &operator_bearer).await?;

        // 4. INV-OP1..2: Active -> Vacant directly is rejected (409 Conflict).
        let (premature_vacate_status, _) = post_json(
            address,
            &format!("/internal/v1/workspaces/{workspace_id}/leadership/vacate"),
            &operator_bearer,
            &OperatorLeadershipScopeRequest {
                scope: Some(query_scope.clone()),
                activity_id: None,
                team_id: None,
                expected_leadership_revision: 1,
            },
        )
        .await?;
        assert_eq!(premature_vacate_status, StatusCode::CONFLICT);

        // 5. Operator failover: Active (rev 1) -> FailoverRequired (rev 2) + LeadershipChanged SSE.
        let (failover_status, failover_body) = post_json(
            address,
            &format!("/internal/v1/workspaces/{workspace_id}/leadership/failover"),
            &operator_bearer,
            &OperatorLeadershipScopeRequest {
                scope: Some(query_scope.clone()),
                activity_id: None,
                team_id: None,
                expected_leadership_revision: 1,
            },
        )
        .await?;
        assert_eq!(failover_status, StatusCode::OK);
        let failover: OperatorLeadershipMutationResponse = serde_json::from_slice(&failover_body)?;
        assert_eq!(failover.record.state, LeadershipStateWire::FailoverRequired);
        assert_eq!(failover.record.leadership_revision, 2);
        assert_eq!(
            failover.record.leader_participant_id,
            Some(leader_participant_id)
        );
        let failover_view = failover
            .leadership
            .as_ref()
            .ok_or("missing projected leadership view after failover")?;
        assert_eq!(failover_view.state, "failover_required");
        assert_eq!(failover_view.leadership_revision, 2);

        let failover_event =
            next_leadership_changed_event(&mut sse_reader, workspace_id, 2).await?;
        assert_eq!(
            failover_event["resourceId"],
            Value::String(workspace_id.to_string())
        );

        // 6. Operator vacate: FailoverRequired (rev 2) -> Vacant (rev 3) + LeadershipChanged SSE.
        let (vacate_status, vacate_body) = post_json(
            address,
            &format!("/internal/v1/workspaces/{workspace_id}/leadership/vacate"),
            &operator_bearer,
            &OperatorLeadershipScopeRequest {
                scope: None,
                activity_id: None,
                team_id: None,
                expected_leadership_revision: 2,
            },
        )
        .await?;
        assert_eq!(vacate_status, StatusCode::OK);
        let vacated: OperatorLeadershipMutationResponse = serde_json::from_slice(&vacate_body)?;
        assert_eq!(vacated.record.state, LeadershipStateWire::Vacant);
        assert_eq!(vacated.record.leadership_revision, 3);
        assert_eq!(vacated.record.leader_participant_id, None);
        let vacated_view = vacated
            .leadership
            .as_ref()
            .ok_or("missing projected leadership view after vacate")?;
        assert_eq!(vacated_view.state, "vacant");
        assert_eq!(vacated_view.leadership_revision, 3);
        assert_eq!(vacated_view.leader_participant_id, None);

        let vacate_event = next_leadership_changed_event(&mut sse_reader, workspace_id, 3).await?;
        assert_eq!(
            vacate_event["resourceId"],
            Value::String(workspace_id.to_string())
        );

        // 7. Readback via GET .../leadership confirms durable Vacant state at revision 3.
        let (view_status, view_body) = send_http_raw(
            address,
            "GET",
            &format!("/internal/v1/workspaces/{workspace_id}/leadership"),
            Some(&operator_bearer),
            b"",
        )
        .await?;
        assert_eq!(view_status, StatusCode::OK);
        let readback: LeadershipViewResponse = serde_json::from_slice(&view_body)?;
        let readback_leadership = readback
            .leadership
            .ok_or("missing leadership readback after vacate")?;
        assert_eq!(readback_leadership.state, "vacant");
        assert_eq!(readback_leadership.leadership_revision, 3);
        assert_eq!(readback_leadership.leader_participant_id, None);

        Ok(())
    }
    .await;

    cancellation.cancel();
    server.await??;
    drop(token_runtime);
    outcome
}
