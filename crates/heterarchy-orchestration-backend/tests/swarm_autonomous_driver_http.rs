//! End-to-end HTTP + SSE acceptance tests for the native Rust Autonomous Swarm Driver:
//! 1. `POST .../swarms/launch` returns `201` immediately (and `200` on `requestId` replay),
//!    autonomously drives Coordinator (`swarm-recruit`) -> Worker -> Verifier -> Coordinator
//!    synthesis -> `SETTLED` (`DELIVERED`) with zero further HTTP calls, strips private JSONL
//!    reasoning, neutralizes terminal `@mentions`, and enforces cross-provider verifier routing.
//! 2. Verifier defect (`[fix-needed]`) -> targeted Worker repair round (without re-running healthy
//!    sibling workers) -> Verifier `ACCEPTED` -> `SETTLED` (`DELIVERED`).
//! 3. `POST .../pause` cancels an in-flight `WORKING` turn (`run.state == ACTIVE`,
//!    `driverStatus == PAUSED`, member returned to `WAKE_QUEUED`), and `POST .../resume`
//!    resumes from durable watermarks to `SETTLED` (`DELIVERED`).
//! 4. Live SSE (`GET /v1/workspaces/{id}/events`) emits BOTH `execution_snapshot_committed`
//!    and `swarm_member_state_changed` immediately while the member is still `WORKING`.

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenIssueRequest, McpTokenLabel, McpTokenRuntime, McpTokenService,
    McpTokenWorker,
};
use heterarchy_orchestration_backend::{
    BackendError, SwarmHostOptions,
    client::OrchestrationHttpClient,
    serve_with_runtime_and_swarm_options,
    wire::autonomy_loop::{ExecutionAuthorWire, PrincipalIdentityWire},
    wire::swarm::{
        AddSwarmMemberRequest, CreateSwarmRunRequest, LaunchAutonomousSwarmRequest,
        LaunchSwarmAgentSlotWire, ListSwarmRunsQuery, PauseAutonomousSwarmRequest,
        PostSwarmMessageRequest, ReadSwarmMessagesQuery, ResumeAutonomousSwarmRequest,
        SwarmRunModeWire,
    },
};
use heterarchy_orchestration_operations::{BrokerClusterConfig, SwarmRoleKind};
use heterarchy_orchestration_runtime::{
    OrchestrationRuntime,
    access::OperatorPolicy,
    execution_supervisor::{CommandOverride, LocalProcessRunnerConfig},
    swarm_autonomous::{
        MAX_BOARD_CHUNK_BYTES, MAX_BOARD_MESSAGE_CHUNKS, MODEL_POLICY_OVERRIDE_MARKER,
        SwarmProfileSlotSpec, resolve_or_create_swarm_profiles, split_board_body_into_chunks,
    },
};
use heterarchy_orchestration_sessions::CliEngine;
use hyper::header::HeaderValue;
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
const TOKEN_PEPPER: [u8; 32] = [0x5A; 32];

struct NonSsdTempDir(PathBuf);

impl NonSsdTempDir {
    fn create(label: &str) -> TestResult<Self> {
        let base = std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
            .map_or_else(|| PathBuf::from("/tmp"), PathBuf::from);
        let raw = base.join(format!(
            "heterarchy-auto-{label}-{}-{}",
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

struct IssuedTokens {
    token_runtime: McpTokenRuntime,
    operator_bearer: String,
    operator_principal: AuthenticatedPrincipal,
}

fn start_tokens(
    database_url: &heterarchy_orchestration_auth::PostgresDatabaseUrl,
) -> TestResult<IssuedTokens> {
    let catalog = McpTokenCatalog::open(database_url)?;
    let (client, worker) = McpTokenWorker::start(McpTokenService::new(TOKEN_PEPPER, catalog))?;
    let issued = client.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("autonomous-swarm-operator".to_owned())?,
        TimestampMillis::new(1_000)?,
    ))?;
    let operator_bearer = format!("Bearer {}", issued.reveal().as_str());
    let operator_principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        issued.metadata().id().into_uuid(),
    ));
    Ok(IssuedTokens {
        token_runtime: McpTokenRuntime::from_parts(client, worker),
        operator_bearer,
        operator_principal,
    })
}

fn reserve_loopback_addr() -> TestResult<SocketAddr> {
    let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    drop(listener);
    Ok(addr)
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

struct AutonomousTestHarness {
    _scratch: NonSsdTempDir,
    worktree: PathBuf,
    state_dir: PathBuf,
    _broker: FakeSingleNodeBroker,
    _pg_schema: heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema,
    token_runtime: McpTokenRuntime,
    runtime: Arc<OrchestrationRuntime>,
    operator_principal: AuthenticatedPrincipal,
    address: SocketAddr,
    auth: HeaderValue,
    bearer_str: String,
    client: OrchestrationHttpClient,
    cancellation: CancellationToken,
    server: JoinHandle<Result<(), BackendError>>,
}

impl AutonomousTestHarness {
    async fn start(label: &str, mock_cli_py: &str, json_stream: bool) -> TestResult<Self> {
        let scratch = NonSsdTempDir::create(label)?;
        let worktree = scratch.path().join("worktree");
        let state_dir = scratch.path().join("mock-state");
        let runtime_root = scratch.path().join("runtime");
        fs::create_dir_all(&worktree)?;
        fs::create_dir_all(&state_dir)?;
        fs::create_dir_all(&runtime_root)?;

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
        let worker_bearer_path = scratch.path().join("worker.token");
        fs::write(&worker_bearer_path, format!("{raw_reveal}\n"))?;
        fs::set_permissions(&worker_bearer_path, fs::Permissions::from_mode(0o600))?;
        let worker_bearer_path = worker_bearer_path.canonicalize()?;

        let rendered = mock_cli_py.replace("__STATE_DIR__", &state_dir.to_string_lossy());
        let runtime = Arc::new(
            OrchestrationRuntime::open_with_broker_cluster(
                &runtime_root,
                pg_schema.database_url(),
                broker.cluster_config()?,
            )?
            .with_operator_policy(OperatorPolicy::new(vec![tokens.operator_principal])?),
        );
        let runner_cfg = LocalProcessRunnerConfig::new()
            .with_command_override(CommandOverride::new("/usr/bin/python3", ["-c", &rendered]))
            .with_json_stream(json_stream);
        let swarm_options = SwarmHostOptions::default()
            .with_worker_bearer_file(worker_bearer_path)
            .with_process_runner_config(runner_cfg);

        let address = reserve_loopback_addr()?;
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve_with_runtime_and_swarm_options(
            Arc::clone(&runtime),
            address,
            tokens.token_runtime.client(),
            None,
            swarm_options,
            cancellation.clone(),
        ));
        wait_for_ready(address).await?;

        let auth = HeaderValue::from_str(&tokens.operator_bearer)?;
        let client = OrchestrationHttpClient::new(address, Duration::from_secs(10))?;
        Ok(Self {
            _scratch: scratch,
            worktree,
            state_dir,
            _broker: broker,
            _pg_schema: pg_schema,
            token_runtime: tokens.token_runtime,
            runtime,
            operator_principal: tokens.operator_principal,
            address,
            auth,
            bearer_str: tokens.operator_bearer,
            client,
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

fn base_launch_request(
    request_id: Uuid,
    prompt: &str,
    worktree: &Path,
) -> LaunchAutonomousSwarmRequest {
    LaunchAutonomousSwarmRequest {
        request_id: request_id.to_string(),
        title: Some("Native Autonomous Swarm Test".to_owned()),
        prompt: prompt.to_owned(),
        mode: SwarmRunModeWire {
            kind: "STANDALONE".to_owned(),
            hybrid_target: None,
        },
        execution_style: Some("AUTONOMOUS".to_owned()),
        count: 4,
        coordinator_provider: "codex".to_owned(),
        coordinator_model_id: "gpt-6.2-astra".to_owned(),
        coordinator_effect: "high".to_owned(),
        agent_slots: Vec::new(),
        excluded_models: Vec::new(),
        approval_mode: Some("workspace-write".to_owned()),
        permissions: None,
        default_worktree_path: worktree.to_string_lossy().into_owned(),
        scope: None,
        forge_session_id: None,
        participant_id: None,
        start_from_wave_index: None,
        prior_wave_context: None,
        reused_roster_names: Vec::new(),
    }
}

const EMIT_HELPERS_PY: &str = r#"import json
import os
import urllib.request

STATE_DIR = "__STATE_DIR__"
ws_id = os.environ["HETERARCHY_WORKSPACE_ID"]
run_id = os.environ["HETERARCHY_SWARM_RUN_ID"]
member_id = os.environ["HETERARCHY_SWARM_MEMBER_ID"]
attempt = int(os.environ.get("HETERARCHY_ATTEMPT", "1"))
addr = os.environ["HETERARCHY_ORCHESTRATION_BACKEND_ADDR"]
with open(os.environ["HETERARCHY_ORCHESTRATION_BEARER_FILE"], "r", encoding="utf-8") as fh:
    token = fh.read().strip()

req = urllib.request.Request(
    f"http://{addr}/v1/workspaces/{ws_id}/swarms/{run_id}",
    headers={"Authorization": f"Bearer {token}"},
)
with urllib.request.urlopen(req, timeout=5) as resp:
    snap = json.loads(resp.read().decode("utf-8"))

me = next(m for m in snap["members"] if m["memberId"] == member_id)
roster_name = me["rosterName"]
engine = (me.get("executionPreference") or {}).get("cliEngine", "codex")

def emit(text):
    if engine == "codex":
        print(json.dumps({"type": "item.completed", "item": {"type": "reasoning", "text": "PRIVATE_THINKING_DO_NOT_LEAK"}}), flush=True)
        print(json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": text}}), flush=True)
        print(json.dumps({"type": "turn.completed", "usage": {"reasoning_tokens": 7}}), flush=True)
    elif engine == "claude":
        print(json.dumps({"type": "assistant", "message": {"content": [{"type": "thinking", "thinking": "PRIVATE_THINKING_DO_NOT_LEAK"}, {"type": "text", "text": text}]}}), flush=True)
        print(json.dumps({"type": "result", "subtype": "success", "result": text}), flush=True)
    else:
        print(json.dumps({"event": "step_update", "step_update": {"step_type": "thinking", "summary": "PRIVATE_THINKING_DO_NOT_LEAK"}}), flush=True)
        print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": text}}), flush=True)
        print(json.dumps({"event": "result", "result": {"status": "SUCCESS"}}), flush=True)
"#;

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn autonomous_launch_runs_full_lifecycle_to_settled_and_replays_idempotently() -> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
if roster_name == "coordinator" and attempt == 1:
    emit("""Plan summary for autonomous run.

```swarm-recruit
{{
  "members": [
    {{ "rosterName": "worker-1", "role": "worker", "model": "gpt-6.2-astra", "effect": "high", "brief": "OWNED_FILES: `src/engine.rs`\nImplement native swarm loop." }},
    {{ "rosterName": "verifier-1", "role": "verifier", "model": "gpt-6.2-astra", "effect": "high", "brief": "Independently verify engine changes." }}
  ]
}}
```""")
elif roster_name == "worker-1":
    emit("Implemented native engine slice in src/engine.rs with targeted checks passing.")
elif roster_name == "verifier-1":
    emit("Inspected src/engine.rs and verified all invariants. VERDICT: ACCEPTED")
elif roster_name == "coordinator":
    emit("[done] Delivery complete. Reviewed outputs from @worker-1 and @verifier-1.")
else:
    emit("Unhandled member: " + roster_name)
"#
    );

    let harness = AutonomousTestHarness::start("full-lifecycle", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_req_id = Uuid::now_v7();
    let launch_req = base_launch_request(
        launch_req_id,
        "Implement and verify native autonomous swarm loop",
        &harness.worktree,
    );

    let launched = harness
        .client
        .launch_autonomous_swarm(&harness.auth, workspace_id, &launch_req)
        .await?;
    assert!(!launched.replayed);
    assert_eq!(launched.run.state, "ACTIVE");
    assert_eq!(launched.driver_status, "RUNNING");
    assert_eq!(launched.members.len(), 1);
    assert_eq!(launched.members[0].roster_name, "coordinator");

    // Idempotent replay with same requestId returns same run without starting a duplicate run.
    let replayed = harness
        .client
        .launch_autonomous_swarm(&harness.auth, workspace_id, &launch_req)
        .await?;
    assert!(replayed.replayed);
    assert_eq!(replayed.run.swarm_run_id, launched.run.swarm_run_id);

    // Zero further HTTP mutation calls: wait passively for backend daemon to finish to SETTLED!
    let swarm_run_id = launched.run.swarm_run_id;
    let deadline = Instant::now() + RUN_DEADLINE;
    let final_inspection = loop {
        let snap = harness
            .client
            .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
            .await?;
        if snap.run.state == "SETTLED" && snap.driver_status.as_deref() == Some("IDLE") {
            break snap;
        }
        assert_ne!(
            snap.run.state, "ABORTED",
            "run aborted unexpectedly: {snap:?}"
        );
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for SETTLED; last snapshot: {snap:?}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    };

    assert_eq!(final_inspection.run.state, "SETTLED");
    assert_eq!(final_inspection.driver_status.as_deref(), Some("IDLE"));
    assert_eq!(
        final_inspection.terminal_disposition.as_deref(),
        Some("DELIVERED")
    );
    assert!(
        final_inspection
            .terminal_summary
            .as_deref()
            .is_some_and(|summary| {
                summary.contains("Delivery complete. Reviewed outputs from")
                    && !summary.contains("[done]")
            }),
        "expected cleaned terminalSummary on settled inspection, got: {:?}",
        final_inspection.terminal_summary
    );
    assert_eq!(final_inspection.members.len(), 3);
    let verifier = final_inspection
        .members
        .iter()
        .find(|m| m.roster_name == "verifier-1")
        .ok_or("missing verifier-1")?;
    // Monoculture broken: verifier routed away from coordinator's Codex provider.
    assert_ne!(
        verifier
            .execution_preference
            .as_ref()
            .map(|p| p.cli_engine.as_str()),
        Some("codex")
    );
    assert!(
        final_inspection
            .verdicts
            .iter()
            .any(|v| v.verifier_member_id == verifier.member_id && v.outcome == "ACCEPTED")
    );
    // Neutralized terminal mentions keep workers/verifiers in WAITING (not re-queued to WAKE_QUEUED).
    for member in &final_inspection.members {
        assert_eq!(
            member.member_state, "WAITING",
            "member {} should be WAITING after terminal [done], got {}",
            member.roster_name, member.member_state
        );
    }

    let board = harness
        .client
        .read_swarm_messages(
            &harness.auth,
            workspace_id,
            swarm_run_id,
            &ReadSwarmMessagesQuery {
                channel_id: None,
                since_sequence: None,
                limit: Some(64),
            },
        )
        .await?;
    for msg in &board.messages {
        assert!(
            !msg.body.contains("PRIVATE_THINKING_DO_NOT_LEAK"),
            "private reasoning leaked to #main: {}",
            msg.body
        );
    }
    let last_msg = board.messages.last().ok_or("expected board messages")?;
    assert!(last_msg.body.contains("[done]"));
    assert!(last_msg.body.contains("`worker-1`"));
    assert!(last_msg.body.contains("`verifier-1`"));

    harness.shutdown().await
}

#[tokio::test]
async fn autonomous_verifier_defect_triggers_targeted_worker_repair_and_reverify_to_settled()
-> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
if roster_name == "coordinator" and attempt == 1:
    emit("""Recruiting two workers and one verifier.

```swarm-recruit
{{
  "members": [
    {{ "rosterName": "worker-1", "role": "worker", "model": "gpt-6-luna", "effect": "high", "brief": "OWNED_FILES: `src/parser.rs`\nBuild parser." }},
    {{ "rosterName": "worker-2", "role": "worker", "model": "gemini-4-carbon", "effect": "high", "brief": "OWNED_FILES: `src/format.rs`\nBuild formatter." }},
    {{ "rosterName": "verifier-1", "role": "verifier", "model": "gemini-4-hydrogen", "effect": "high", "brief": "Verify parser and formatter." }}
  ]
}}
```""")
elif roster_name == "worker-1" and attempt == 1:
    emit("Initial parser implementation done.")
elif roster_name == "worker-1" and attempt == 2:
    emit("Fixed parser.rs:42 boundary check defect.")
elif roster_name == "worker-2":
    emit("Formatter implementation done cleanly.")
elif roster_name == "verifier-1" and attempt == 1:
    emit("@worker-1 [fix-needed] missing boundary check in src/parser.rs:42")
elif roster_name == "verifier-1" and attempt == 2:
    emit("Re-verified src/parser.rs:42 fix and src/format.rs. VERDICT: ACCEPTED")
elif roster_name == "coordinator":
    emit("[done] All repairs verified and ready.")
else:
    emit("Unexpected member: " + roster_name)
"#
    );

    let harness = AutonomousTestHarness::start("repair-loop", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_req = base_launch_request(
        Uuid::now_v7(),
        "Build parser and formatter with independent verification",
        &harness.worktree,
    );
    let launched = harness
        .client
        .launch_autonomous_swarm(&harness.auth, workspace_id, &launch_req)
        .await?;
    let swarm_run_id = launched.run.swarm_run_id;

    let deadline = Instant::now() + RUN_DEADLINE;
    let final_snap = loop {
        let snap = harness
            .client
            .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
            .await?;
        if snap.run.state == "SETTLED" && snap.driver_status.as_deref() == Some("IDLE") {
            break snap;
        }
        assert_ne!(
            snap.run.state, "ABORTED",
            "run aborted unexpectedly: {snap:?}"
        );
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for repair SETTLED: {snap:?}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    };

    assert_eq!(
        final_snap.terminal_disposition.as_deref(),
        Some("DELIVERED")
    );
    let w1 = final_snap
        .members
        .iter()
        .find(|m| m.roster_name == "worker-1")
        .ok_or("missing worker-1")?;
    let w2 = final_snap
        .members
        .iter()
        .find(|m| m.roster_name == "worker-2")
        .ok_or("missing worker-2")?;
    let v1 = final_snap
        .members
        .iter()
        .find(|m| m.roster_name == "verifier-1")
        .ok_or("missing verifier-1")?;
    assert_eq!(w1.turns_used, 2, "worker-1 must run targeted repair turn");
    assert_eq!(
        w2.turns_used, 1,
        "healthy worker-2 must not be re-dispatched"
    );
    assert_eq!(v1.turns_used, 2, "verifier-1 must re-verify after repair");

    harness.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn pause_stops_inflight_turn_requeues_member_and_resume_finishes_to_settled() -> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
import time

if roster_name == "coordinator" and attempt == 1:
    emit("""```swarm-recruit
{{
  "members": [
    {{ "rosterName": "worker-1", "role": "worker", "model": "gpt-6-luna", "effect": "high", "brief": "OWNED_FILES: `src/pause.rs`\nLong worker task." }},
    {{ "rosterName": "verifier-1", "role": "verifier", "model": "gemini-4-hydrogen", "effect": "high", "brief": "Verify pause.rs." }}
  ]
}}
```""")
elif roster_name == "worker-1":
    allow_file = os.path.join(STATE_DIR, "allow_worker_finish")
    if not os.path.exists(allow_file):
        with open(os.path.join(STATE_DIR, "worker_working"), "w") as f:
            f.write("working\n")
        for _ in range(300):
            if os.path.exists(allow_file):
                break
            time.sleep(0.1)
    emit("Worker finished after resume.")
elif roster_name == "verifier-1":
    emit("Verified resumed worker output. VERDICT: ACCEPTED")
elif roster_name == "coordinator":
    emit("[done] Resumed delivery complete.")
else:
    emit("Unexpected member: " + roster_name)
"#
    );

    let harness = AutonomousTestHarness::start("pause-resume", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_req = base_launch_request(
        Uuid::now_v7(),
        "Run pause and resume verification",
        &harness.worktree,
    );
    let launched = harness
        .client
        .launch_autonomous_swarm(&harness.auth, workspace_id, &launch_req)
        .await?;
    let swarm_run_id = launched.run.swarm_run_id;

    // Wait until worker-1 is actively WORKING inside its mock CLI process.
    let worker_marker = harness.state_dir.join("worker_working");
    let wait_working_deadline = Instant::now() + RUN_DEADLINE;
    loop {
        if worker_marker.exists() {
            let snap = harness
                .client
                .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
                .await?;
            if snap
                .members
                .iter()
                .any(|m| m.roster_name == "worker-1" && m.member_state == "WORKING")
            {
                break;
            }
        }
        if Instant::now() >= wait_working_deadline {
            return Err("timed out waiting for worker-1 to enter WORKING".into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }

    // Pause while worker-1 is WORKING.
    let paused = harness
        .client
        .pause_autonomous_swarm(
            &harness.auth,
            workspace_id,
            swarm_run_id,
            &PauseAutonomousSwarmRequest {
                request_id: Some(Uuid::now_v7().to_string()),
            },
        )
        .await?;
    assert_eq!(paused.run.state, "ACTIVE");
    assert_eq!(paused.driver_status, "PAUSED");
    assert_eq!(paused.terminal_disposition, None);
    assert_eq!(paused.terminal_summary, None);
    let paused_worker = paused
        .members
        .iter()
        .find(|m| m.roster_name == "worker-1")
        .ok_or("missing worker-1 after pause")?;
    assert_eq!(
        paused_worker.member_state, "WAKE_QUEUED",
        "paused in-flight member must return to WAKE_QUEUED, got {}",
        paused_worker.member_state
    );

    // Unblock worker-1 and resume from durable watermarks.
    fs::write(harness.state_dir.join("allow_worker_finish"), "go\n")?;
    let resumed = harness
        .client
        .resume_autonomous_swarm(
            &harness.auth,
            workspace_id,
            swarm_run_id,
            &ResumeAutonomousSwarmRequest {
                request_id: Uuid::now_v7().to_string(),
                default_worktree_path: harness.worktree.to_string_lossy().into_owned(),
                approval_mode: Some("workspace-write".to_owned()),
                permissions: None,
                excluded_models: Vec::new(),
                forge_session_id: None,
            },
        )
        .await?;
    assert_eq!(resumed.run.state, "ACTIVE");
    assert_eq!(resumed.driver_status, "RUNNING");
    assert_eq!(resumed.terminal_summary, None);

    let resume_deadline = Instant::now() + RUN_DEADLINE;
    let final_snap = loop {
        let snap = harness
            .client
            .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
            .await?;
        if snap.run.state == "SETTLED" && snap.driver_status.as_deref() == Some("IDLE") {
            break snap;
        }
        assert_ne!(snap.run.state, "ABORTED", "resumed run aborted: {snap:?}");
        if Instant::now() >= resume_deadline {
            return Err(format!("timed out waiting for resumed SETTLED: {snap:?}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    };
    assert_eq!(
        final_snap.terminal_disposition.as_deref(),
        Some("DELIVERED")
    );

    harness.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn live_sse_emits_snapshot_committed_and_member_state_changed_while_member_working()
-> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
import time

with open(os.path.join(STATE_DIR, "coord_started"), "w") as f:
    f.write("started\n")
release = os.path.join(STATE_DIR, "release_coord")
for _ in range(300):
    if os.path.exists(release):
        break
    time.sleep(0.05)
emit("Read-only analysis complete.\nNO_RECRUITMENT_NEEDED")
"#
    );

    let harness = AutonomousTestHarness::start("live-sse", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();

    // Open workspace SSE stream BEFORE launching so zero live events are missed.
    let mut sse_stream = TcpStream::connect(harness.address).await?;
    let sse_req = format!(
        "GET /v1/workspaces/{workspace_id}/events HTTP/1.1\r\n\
         Host: {}\r\n\
         Authorization: {}\r\n\
         Accept: text/event-stream\r\n\r\n",
        harness.address, harness.bearer_str
    );
    sse_stream.write_all(sse_req.as_bytes()).await?;
    let mut sse_reader = BufReader::new(sse_stream);
    let mut status_line = String::new();
    sse_reader.read_line(&mut status_line).await?;
    assert!(
        status_line.contains("200"),
        "expected 200 SSE header, got: {status_line}"
    );
    loop {
        let mut header_line = String::new();
        sse_reader.read_line(&mut header_line).await?;
        if header_line == "\r\n" || header_line == "\n" || header_line.is_empty() {
            break;
        }
    }

    let launch_req = base_launch_request(
        Uuid::now_v7(),
        "Read-only analysis with live SSE snapshot verification",
        &harness.worktree,
    );
    let launched = harness
        .client
        .launch_autonomous_swarm(&harness.auth, workspace_id, &launch_req)
        .await?;
    let swarm_run_id = launched.run.swarm_run_id;
    let coord_id = launched.members[0].member_id.to_string();

    // Read SSE lines BEFORE releasing the blocking coordinator process!
    let mut saw_snapshot_committed = false;
    let mut saw_member_working_event = false;
    let mut snapshot_resource_id: Option<String> = None;

    let sse_deadline = Instant::now() + Duration::from_secs(10);
    while !(saw_snapshot_committed && saw_member_working_event) {
        let remaining = sse_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(format!(
                "timed out waiting for live WORKING SSE events (snapshot={saw_snapshot_committed}, member={saw_member_working_event})"
            )
            .into());
        }
        let mut line = String::new();
        let read_bytes = tokio::time::timeout(remaining, sse_reader.read_line(&mut line)).await??;
        if read_bytes == 0 {
            return Err("SSE stream closed unexpectedly".into());
        }
        let trimmed = line.trim();
        let Some(payload) = trimmed.strip_prefix("data:") else {
            continue;
        };
        let Ok(value) = serde_json::from_str::<Value>(payload.trim()) else {
            continue;
        };
        match value.get("kind").and_then(Value::as_str) {
            Some("execution_snapshot_committed") => {
                saw_snapshot_committed = true;
                snapshot_resource_id = value
                    .get("resourceId")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
            Some("swarm_member_state_changed")
                if saw_snapshot_committed
                    && value.get("resourceId").and_then(Value::as_str)
                        == Some(coord_id.as_str()) =>
            {
                saw_member_working_event = true;
            }
            _ => {}
        }
    }

    // Confirm coordinator is STILL durably WORKING with the exact activeSnapshotId announced on SSE!
    let mid_snap = harness
        .client
        .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
        .await?;
    assert_eq!(mid_snap.members[0].member_state, "WORKING");
    assert_eq!(
        mid_snap.members[0]
            .active_snapshot_id
            .map(|id| id.to_string()),
        snapshot_resource_id
    );

    // Release coordinator so the run settles cleanly.
    fs::write(harness.state_dir.join("release_coord"), "go\n")?;
    let settle_deadline = Instant::now() + RUN_DEADLINE;
    loop {
        let snap = harness
            .client
            .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
            .await?;
        if snap.run.state == "SETTLED" && snap.driver_status.as_deref() == Some("IDLE") {
            assert_eq!(snap.terminal_disposition.as_deref(), Some("DELIVERED"));
            break;
        }
        if Instant::now() >= settle_deadline {
            return Err(format!("timed out waiting for read-only SETTLED: {snap:?}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }

    drop(sse_reader);
    harness.shutdown().await
}

async fn raw_http_post_json(
    address: SocketAddr,
    path: &str,
    bearer: &str,
    body: &Value,
) -> TestResult<(u16, Value)> {
    let encoded = serde_json::to_string(body)?;
    let mut stream = TcpStream::connect(address).await?;
    let request = format!(
        "POST {path} HTTP/1.1\r\n\
         Host: {address}\r\n\
         Authorization: {bearer}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n\
         {encoded}",
        encoded.len()
    );
    stream.write_all(request.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8(raw)?;
    let (head, body_raw) = text
        .split_once("\r\n\r\n")
        .ok_or("malformed HTTP response")?;
    let status_code: u16 = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or("missing HTTP status line")?
        .parse()?;
    let parsed: Value = serde_json::from_str(body_raw)?;
    Ok((status_code, parsed))
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn launch_rejects_unsafe_write_files_pre_side_effect_and_unwraps_sanitized_prompt()
-> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
emit("Read-only inspection done.\nNO_RECRUITMENT_NEEDED")
"#
    );
    let harness = AutonomousTestHarness::start("p4-launch-gate", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_path = format!("/v1/workspaces/{workspace_id}/swarms/launch");

    let oversized_path = format!("src/{}.rs", "a".repeat(520));
    let invalid_cases: Vec<Vec<String>> = vec![
        vec!["../escape.rs".to_owned()],
        vec![".git/config".to_owned()],
        vec!["/etc/passwd".to_owned()],
        vec!["C:\\windows\\system.ini".to_owned()],
        vec![oversized_path],
        (0..65).map(|idx| format!("src/file_{idx}.rs")).collect(),
    ];

    for write_files in invalid_cases {
        let mut req = base_launch_request(Uuid::now_v7(), "Safe prompt", &harness.worktree);
        req.agent_slots = vec![LaunchSwarmAgentSlotWire {
            role: "WORKER".to_owned(),
            provider: "codex".to_owned(),
            model_id: "gpt-6-luna".to_owned(),
            effect: "high".to_owned(),
            objective: Some("Edit owned files".to_owned()),
            allow_subagents: false,
            write_files,
        }];
        let (status, err_json) = raw_http_post_json(
            harness.address,
            &launch_path,
            &harness.bearer_str,
            &serde_json::to_value(&req)?,
        )
        .await?;
        assert_eq!(
            status, 409,
            "unsafe writeFiles must reject with 409: {err_json}"
        );
        assert_eq!(err_json["code"], "UNSAFE_WRITE_FILE_PATH");
        assert_eq!(err_json["retryable"], false);
    }

    // Zero side effects: no Swarm runs persisted in workspace after pre-replay rejections.
    let runs_after_reject = harness
        .client
        .list_swarm_runs(&harness.auth, workspace_id, &ListSwarmRunsQuery::default())
        .await?;
    assert!(
        runs_after_reject.runs.is_empty(),
        "rejected launches must create zero runs"
    );

    // Valid launch with JSON plan envelope, CLI directive, fenced code, and GPT exclusions.
    let envelope_prompt = json!({
        "planTitle": "Unwrapped Plan Title",
        "planPrompt": "::browser-complete{title=\"done\"}\n## Goal\nUse Main(gpt-6-astra/high) on `std::fs::read`.\n```rust\nlet x = std::fs::read(p)?;\n// keep Main(gpt-6-astra/high)\n```"
    })
    .to_string();
    let mut launch_req = base_launch_request(Uuid::now_v7(), &envelope_prompt, &harness.worktree);
    launch_req.title = None;
    launch_req.coordinator_provider = "claude".to_owned();
    launch_req.coordinator_model_id = "claude-opus-5-5".to_owned();
    launch_req.coordinator_effect = "high".to_owned();
    launch_req.excluded_models = vec!["gpt".to_owned()];
    launch_req.prior_wave_context =
        Some("Previous wave ran Luna(gpt-6-luna/max) for backend.".to_owned());

    let launched = harness
        .client
        .launch_autonomous_swarm(&harness.auth, workspace_id, &launch_req)
        .await?;
    assert_eq!(launched.run.title, "Unwrapped Plan Title");

    let board = harness
        .client
        .read_swarm_messages(
            &harness.auth,
            workspace_id,
            launched.run.swarm_run_id,
            &ReadSwarmMessagesQuery {
                since_sequence: None,
                channel_id: None,
                limit: Some(16),
            },
        )
        .await?;
    let initial_body = board
        .messages
        .first()
        .map(|msg| msg.body.as_str())
        .ok_or("missing bootstrap board message")?;
    assert!(initial_body.contains(MODEL_POLICY_OVERRIDE_MARKER));
    assert!(initial_body.contains("claude-opus-5-5/high"));
    assert!(!initial_body.contains("::browser-complete"));
    assert!(!initial_body.contains("\"planPrompt\""));
    assert!(initial_body.contains("`std::fs::read`"));
    assert!(initial_body.contains("// keep Main(gpt-6-astra/high)"));
    assert!(!initial_body.contains("Luna(gpt-6-luna/max)"));

    harness.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn idle_inspection_derives_authoritative_disposition_and_summary_from_board_tags()
-> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
emit("unused")
"#
    );
    let harness = AutonomousTestHarness::start("p3-board-tags", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();

    // Create a standalone run directly (no in-memory driver entry, simulating post-restart).
    let created = harness
        .client
        .create_swarm_run(
            &harness.auth,
            workspace_id,
            &CreateSwarmRunRequest {
                request_id: Uuid::now_v7().to_string(),
                title: "Post-restart tag authority test".to_owned(),
                mode: SwarmRunModeWire {
                    kind: "STANDALONE".to_owned(),
                    hybrid_target: None,
                },
                max_members: 4,
                max_spawn_depth: 1,
                max_total_turns: 12,
                required_verifier_quorum: 1,
                allow_worker_all_mention: false,
                baseline_commit_oid: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                baseline_tree_blake3_hex: "bb".repeat(32),
                scope: None,
                excluded_models: Vec::new(),
            },
        )
        .await?;
    let swarm_run_id = created.run.swarm_run_id;
    let main_channel_id = created.main_channel.channel_id;
    let coord_member_id = Uuid::now_v7();

    let profiles = resolve_or_create_swarm_profiles(
        &harness.runtime,
        &[SwarmProfileSlotSpec {
            member_id: coord_member_id,
            role_kind: SwarmRoleKind::Coordinator,
            provider: CliEngine::Codex,
            model_id: "gpt-6.2-astra".to_owned(),
            effect: "high".to_owned(),
        }],
        &std::collections::BTreeSet::new(),
        1_700_200_000_000,
    )?;
    let coord_profile_id = profiles
        .get(&coord_member_id)
        .ok_or("missing resolved coordinator profile")?
        .profile_id
        .into_uuid();

    harness
        .client
        .add_swarm_member(
            &harness.auth,
            workspace_id,
            swarm_run_id,
            &AddSwarmMemberRequest {
                member_id: coord_member_id.to_string(),
                roster_name: "coordinator".to_owned(),
                role_kind: "COORDINATOR".to_owned(),
                parent_member_id: None,
                workspace_mode: "INHERIT".to_owned(),
                worktree_path: None,
                identity: ExecutionAuthorWire {
                    profile_id: coord_profile_id.to_string(),
                    participant_id: Uuid::now_v7().to_string(),
                    principal: PrincipalIdentityWire::from_principal(harness.operator_principal),
                },
                initial_channels: vec!["main".to_owned()],
            },
        )
        .await?;

    // 1) Unstarted Active run (0 turns, no coordinator post) -> disposition None, summary None.
    let unstarted = harness
        .client
        .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
        .await?;
    assert_eq!(unstarted.driver_status.as_deref(), Some("IDLE"));
    assert_eq!(unstarted.terminal_disposition, None);
    assert_eq!(unstarted.terminal_summary, None);

    // 2) Multi-chunk [hold] post with clean prose -> HOLD_UNRESOLVED + reassembled summary.
    let long_prose = format!(
        "Clean summary start.\n{}",
        "Verified chunk payload line.\n".repeat(700)
    );
    let hold_chunks = split_board_body_into_chunks(
        "[hold]",
        &long_prose,
        "\n",
        MAX_BOARD_CHUNK_BYTES,
        MAX_BOARD_MESSAGE_CHUNKS,
    )?;
    assert!(hold_chunks.len() >= 2);
    for chunk in hold_chunks {
        harness
            .client
            .post_swarm_message(
                &harness.auth,
                workspace_id,
                swarm_run_id,
                &PostSwarmMessageRequest {
                    message_id: Uuid::now_v7().to_string(),
                    channel_id: Some(main_channel_id.to_string()),
                    author_member_id: Some(coord_member_id.to_string()),
                    body: chunk,
                },
            )
            .await?;
    }
    let after_hold = harness
        .client
        .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
        .await?;
    assert_eq!(after_hold.driver_status.as_deref(), Some("IDLE"));
    assert_eq!(
        after_hold.terminal_disposition.as_deref(),
        Some("HOLD_UNRESOLVED")
    );
    let hold_summary = after_hold
        .terminal_summary
        .as_deref()
        .ok_or("expected reassembled terminalSummary")?;
    assert!(hold_summary.starts_with("Clean summary start."));
    assert!(!hold_summary.contains("[실행 계획 컨텍스트"));
    assert!(!hold_summary.contains("[hold]"));

    // 3) Subsequent [decision-needed] post updates disposition and summary authoritatively.
    harness
        .client
        .post_swarm_message(
            &harness.auth,
            workspace_id,
            swarm_run_id,
            &PostSwarmMessageRequest {
                message_id: Uuid::now_v7().to_string(),
                channel_id: Some(main_channel_id.to_string()),
                author_member_id: Some(coord_member_id.to_string()),
                body: "[decision-needed]\nChoose lease adoption vs fail-closed.".to_owned(),
            },
        )
        .await?;
    let after_decision = harness
        .client
        .get_swarm_run_snapshot(&harness.auth, workspace_id, swarm_run_id)
        .await?;
    assert_eq!(
        after_decision.terminal_disposition.as_deref(),
        Some("NEEDS_USER_DECISION")
    );
    assert_eq!(
        after_decision.terminal_summary.as_deref(),
        Some("Choose lease adoption vs fail-closed.")
    );

    harness.shutdown().await
}
