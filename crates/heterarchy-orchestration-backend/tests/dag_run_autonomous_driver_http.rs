//! End-to-end HTTP + SSE acceptance tests for the native Rust Autonomous DAG-Run Graph Driver:
//! 1. `POST /v1/workspaces/{id}/dag-runs/launch` returns `201` immediately (`200` on `requestId`
//!    replay), injects `HETERARCHY_DAG_RUN_ID` / `HETERARCHY_DAG_MEMBER_ID`, and autonomously drives
//!    Coordinator (`dag-recruit`) -> Worker -> cross-provider Verifier -> `SETTLED` (`DELIVERED`)
//!    with real worktree tree-digest recapture and bounded monotonically fenced `<=90s` leases.
//! 2. Verifier defect (`[fix-needed]`) triggers quiescence-gated replan + targeted Worker repair
//!    (without re-running healthy sibling workers) -> Verifier `ACCEPTED` -> `SETTLED`.
//! 3. `POST .../pause` cancels an in-flight `WORKING` turn (`run.state == ACTIVE`,
//!    `driverStatus == PAUSED`, member returned to `WAKE_QUEUED`), and `POST .../resume` resumes
//!    from durable watermarks to `SETTLED` while failing closed (`409 MISSING_EXECUTION_PREFERENCE`)
//!    when a member profile lacks an `ExecutionPreference`.
//! 4. Live SSE (`GET /v1/workspaces/{id}/events`) emits `execution_snapshot_committed` and
//!    `dag_run_member_state_changed` while the member is `WORKING`.
//! 5. Pre-side-effect launch guards reject unsafe `writeFiles` (`409 UNSAFE_WRITE_FILE_PATH`),
//!    invalid/removed execution plans (`422 INVALID_EXECUTION_PLAN`), invalid staffing policies
//!    (`422 INVALID_STAFFING_POLICY`), and missing write worktrees (`409 INVALID_WORKTREE_PATH`),
//!    unwrap/sanitize plan envelopes, and execute manual `STAGED_DAG_WAVES` rosters cleanly.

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
    BackendError, DagRunHostOptions,
    client::OrchestrationHttpClient,
    serve_with_runtime_and_dag_run_options,
    wire::autonomy_loop::{ExecutionAuthorWire, PrincipalIdentityWire},
    wire::dag_run::{
        AddDagRunMemberRequest, CreateDagRunRequest, DagRunInspectionResponse,
        LaunchAcceptanceCriterionWire, LaunchAutonomousDagRunRequest, LaunchDagRunAgentSlotWire,
        PauseAutonomousDagRunRequest, ReadDagRunEventsQuery, ResumeAutonomousDagRunRequest,
    },
};
use heterarchy_orchestration_operations::BrokerClusterConfig;
use heterarchy_orchestration_runtime::{
    OrchestrationRuntime,
    access::OperatorPolicy,
    dag_run_autonomous::MODEL_POLICY_OVERRIDE_MARKER,
    execution_supervisor::{CommandOverride, LocalProcessRunnerConfig},
};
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
            .map(PathBuf::from)
            .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
            .unwrap_or_else(|| PathBuf::from("/tmp"));
        let raw = base.join(format!(
            "heterarchy-dag-auto-{label}-{}-{}",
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
        McpTokenLabel::new("autonomous-dag-run-operator".to_owned())?,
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
        fs::write(worktree.join("README.md"), "baseline\n")?;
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
        let dag_run_options = DagRunHostOptions::default()
            .with_worker_bearer_file(worker_bearer_path)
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
) -> LaunchAutonomousDagRunRequest {
    LaunchAutonomousDagRunRequest {
        request_id: request_id.to_string(),
        title: Some("Native Autonomous DAG Run Test".to_owned()),
        prompt: prompt.to_owned(),
        execution_style: Some("AUTONOMOUS".to_owned()),
        execution_plan: None,
        staffing_policy: None,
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
        team_id: None,
        organization_id: None,
        start_from_wave_index: None,
        prior_wave_context: None,
        reused_roster_names: Vec::new(),
        acceptance_criteria: Vec::new(),
        capture_baseline: None,
    }
}

const EMIT_HELPERS_PY: &str = r#"import json
import os
import urllib.request

STATE_DIR = "__STATE_DIR__"
ws_id = os.environ["HETERARCHY_WORKSPACE_ID"]
run_id = os.environ["HETERARCHY_DAG_RUN_ID"]
member_id = os.environ["HETERARCHY_DAG_MEMBER_ID"]
attempt = int(os.environ.get("HETERARCHY_ATTEMPT", "1"))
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
async fn autonomous_graph_launch_runs_full_3_wave_lifecycle_to_settled_and_replays_idempotently()
-> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
if roster_name == "coordinator" and attempt == 1:
    emit("""Plan summary for autonomous graph run.

```dag-recruit
{{
  "members": [
    {{ "rosterName": "worker-1", "role": "worker", "model": "gpt-6.2-astra", "effect": "high", "brief": "OWNED_FILES: `src/engine.rs`\nImplement native DAG graph loop." }},
    {{ "rosterName": "verifier-1", "role": "verifier", "model": "gpt-6.2-astra", "effect": "high", "brief": "Independently verify engine changes." }}
  ]
}}
```""")
elif roster_name == "worker-1":
    os.makedirs(os.path.join(os.getcwd(), "src"), exist_ok=True)
    with open(os.path.join(os.getcwd(), "src", "engine.rs"), "w", encoding="utf-8") as fh:
        fh.write("pub fn settled() -> bool {{ true }}\n")
    emit("Implemented native engine slice in src/engine.rs with targeted checks passing.")
elif roster_name == "verifier-1":
    emit("Inspected src/engine.rs and verified all invariants. VERDICT: ACCEPTED")
else:
    emit("Unhandled member: " + roster_name)
"#
    );

    let harness = AutonomousTestHarness::start("full-lifecycle", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_req_id = Uuid::now_v7();
    let mut launch_req = base_launch_request(
        launch_req_id,
        "Split into worker-1, worker-2, worker-3, and worker-4 slices.",
        &harness.worktree,
    );
    launch_req.count = 3;

    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    assert!(!launched.replayed);
    assert_eq!(launched.run.state, "ACTIVE");
    assert_eq!(launched.run.execution_plan, "GRAPH");
    assert_eq!(launched.run.staffing_policy, "AUTO");
    assert_eq!(launched.run.max_members, 3);
    assert_ne!(launched.run.baseline_commit_oid, "a".repeat(40));
    assert_ne!(launched.run.baseline_tree_blake3_hex, "bb".repeat(32));
    assert_eq!(launched.driver_status, "RUNNING");
    assert_eq!(launched.members.len(), 1);
    assert_eq!(launched.members[0].roster_name, "coordinator");

    let replayed = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    assert!(replayed.replayed);
    assert_eq!(replayed.run.dag_run_id, launched.run.dag_run_id);

    let dag_run_id = launched.run.dag_run_id;
    let deadline = Instant::now() + RUN_DEADLINE;
    let final_inspection = loop {
        let snap = harness
            .client
            .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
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
    assert_ne!(
        final_inspection.run.converged_tree_blake3_hex.as_deref(),
        Some(launched.run.baseline_tree_blake3_hex.as_str())
    );
    assert!(final_inspection.run.converged_diff_digest_hex.is_some());
    assert_eq!(final_inspection.members.len(), 3);

    let verifier = final_inspection
        .members
        .iter()
        .find(|m| m.roster_name == "verifier-1")
        .ok_or("missing verifier-1")?;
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

    let events_page = harness
        .client
        .read_dag_run_events(
            &harness.auth,
            workspace_id,
            dag_run_id,
            &ReadDagRunEventsQuery {
                after_seq: None,
                limit: Some(64),
            },
        )
        .await?;
    assert!(!events_page.events.is_empty());
    for ev in &events_page.events {
        assert!(
            !ev.body.contains("PRIVATE_THINKING_DO_NOT_LEAK"),
            "private reasoning leaked into ops_dag_run_events: {}",
            ev.body
        );
    }

    let conn = heterarchy_orchestration_operations::pg_db::Connection::open_postgres_read_only(
        harness.runtime.database_url(),
    )?;
    let mut stmt = conn.prepare(
        "SELECT lease_revision, lease_expires_at_ms - committed_at_ms \
         FROM ops_assignment_execution_snapshots \
         WHERE workspace_id = ?1 \
         ORDER BY lease_revision ASC",
    )?;
    let rows: Vec<(i64, i64)> = stmt
        .query_map([workspace_id.as_bytes().as_slice()], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        rows.len() >= 3,
        "expected >=3 committed snapshots (coord, worker, verifier), got {}",
        rows.len()
    );
    for pair in rows.windows(2) {
        assert!(
            pair[0].0 < pair[1].0,
            "lease_revision must strictly increase across turns: {rows:?}"
        );
    }
    for (rev, ttl_ms) in &rows {
        assert!(
            (1..=90_000).contains(ttl_ms),
            "lease TTL on revision {rev} must be bounded by 90s (got {ttl_ms}ms)"
        );
    }

    harness.shutdown().await
}

#[tokio::test]
async fn autonomous_verifier_defect_triggers_quiescence_replan_targeted_worker_repair_and_settled()
-> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
if roster_name == "coordinator" and attempt == 1:
    emit("""Recruiting two workers and one verifier.

```dag-recruit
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
elif roster_name == "verifier-1" and attempt >= 2:
    emit("Re-verified src/parser.rs:42 fix and src/format.rs. VERDICT: ACCEPTED")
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
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    let dag_run_id = launched.run.dag_run_id;

    let deadline = Instant::now() + RUN_DEADLINE;
    let final_snap = loop {
        let snap = harness
            .client
            .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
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
    assert!(
        v1.turns_used >= 2,
        "verifier-1 must re-verify after repair (turns_used={})",
        v1.turns_used
    );

    harness.shutdown().await
}

/// Mock helpers that let a Verifier read the server's current acceptance pass token from the
/// latest event addressed to it (`None` for ordinary wave verification turns).
const ACCEPTANCE_HELPERS_PY: &str = r#"
import re

def latest_directive_body():
    req = urllib.request.Request(
        f"http://{addr}/v1/workspaces/{ws_id}/dag-runs/{run_id}/events?limit=128",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(req, timeout=5) as resp:
        events = json.loads(resp.read().decode("utf-8"))["events"]
    mine = [e["body"] for e in events if e["body"].lstrip().lower().startswith("@" + roster_name.lower())]
    return mine[-1] if mine else ""

def acceptance_token():
    found = re.search(r"\[acceptance-pass #([0-9a-f]{6})\]", latest_directive_body())
    return found.group(1) if found else None

def bump(name):
    path = os.path.join(STATE_DIR, name)
    count = int(open(path).read()) + 1 if os.path.exists(path) else 1
    with open(path, "w") as fh:
        fh.write(str(count))
    return count
"#;

const ACCEPTANCE_PLAN_PY: &str = r#"
if roster_name == "coordinator" and attempt == 1:
    emit("""Recruiting one worker and one verifier.

```dag-recruit
{
  "members": [
    { "rosterName": "worker-1", "role": "worker", "model": "gpt-6.2-astra", "effect": "high", "brief": "OWNED_FILES: `src/engine.rs`\nImplement engine." },
    { "rosterName": "verifier-1", "role": "verifier", "model": "gpt-6.2-astra", "effect": "high", "brief": "Independently verify engine changes." }
  ]
}
```""")
elif roster_name == "worker-1":
    os.makedirs(os.path.join(os.getcwd(), "src"), exist_ok=True)
    with open(os.path.join(os.getcwd(), "src", "engine.rs"), "w", encoding="utf-8") as fh:
        fh.write("pub fn settled() -> bool { true }\n")
    emit("Implemented src/engine.rs. All criteria are met.")
"#;

fn launch_with_criteria(
    worktree: &Path,
    criteria: &[(&str, &str)],
    capture_baseline: Option<bool>,
) -> LaunchAutonomousDagRunRequest {
    let mut request = base_launch_request(Uuid::now_v7(), "Build the engine slice", worktree);
    request.acceptance_criteria = criteria
        .iter()
        .map(|(id, text)| LaunchAcceptanceCriterionWire {
            id: (*id).to_owned(),
            text: (*text).to_owned(),
        })
        .collect();
    request.capture_baseline = capture_baseline;
    request
}

async fn wait_for_driver_stop(
    harness: &AutonomousTestHarness,
    workspace_id: Uuid,
    dag_run_id: Uuid,
) -> TestResult<DagRunInspectionResponse> {
    let deadline = Instant::now() + RUN_DEADLINE;
    loop {
        let snap = harness
            .client
            .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
            .await?;
        if snap.driver_status.as_deref() != Some("RUNNING") {
            return Ok(snap);
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for the driver to stop: {snap:?}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn read_event_bodies(
    harness: &AutonomousTestHarness,
    workspace_id: Uuid,
    dag_run_id: Uuid,
) -> TestResult<Vec<String>> {
    let page = harness
        .client
        .read_dag_run_events(
            &harness.auth,
            workspace_id,
            dag_run_id,
            &ReadDagRunEventsQuery {
                after_seq: None,
                limit: Some(128),
            },
        )
        .await?;
    Ok(page.events.into_iter().map(|ev| ev.body).collect())
}

async fn raw_http_get_json(address: SocketAddr, path: &str, bearer: &str) -> TestResult<Value> {
    let mut stream = TcpStream::connect(address).await?;
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: {bearer}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let text = String::from_utf8(raw)?;
    let (_, body) = text
        .split_once("\r\n\r\n")
        .ok_or("malformed HTTP response")?;
    Ok(serde_json::from_str(body)?)
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn acceptance_criteria_settle_only_after_verifier_reports_met_with_server_token() -> TestResult
{
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}{ACCEPTANCE_HELPERS_PY}{ACCEPTANCE_PLAN_PY}
elif roster_name == "verifier-1":
    tok = acceptance_token()
    if tok is None:
        emit("Ran the checks on src/engine.rs. VERDICT: ACCEPTED")
    elif bump("acceptance") == 1:
        emit("CRITERION engine-file #zzzzzz: met - stale token\nCRITERION engine-file #" + tok + ": met")
    else:
        emit("Checked.\nCRITERION engine-file #" + tok + ": met - read src/engine.rs: defines settled() returning true")
else:
    emit("Unhandled member: " + roster_name)
"#
    );
    let harness = AutonomousTestHarness::start("acceptance-met", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_req = launch_with_criteria(
        &harness.worktree,
        &[("engine-file", "src/engine.rs exists and defines settled()")],
        Some(true),
    );
    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    let dag_run_id = launched.run.dag_run_id;

    let final_snap = wait_for_driver_stop(&harness, workspace_id, dag_run_id).await?;
    assert_eq!(final_snap.run.state, "SETTLED", "{final_snap:?}");
    assert_eq!(
        final_snap.terminal_disposition.as_deref(),
        Some("DELIVERED")
    );
    assert_eq!(final_snap.acceptance_criteria.len(), 1);
    let criterion = &final_snap.acceptance_criteria[0];
    assert_eq!(criterion.id, "engine-file");
    assert_eq!(criterion.status, "MET");
    assert_eq!(
        criterion.evidence.as_deref(),
        Some("read src/engine.rs: defines settled() returning true")
    );

    let bodies = read_event_bodies(&harness, workspace_id, dag_run_id).await?;
    let passes = bodies
        .iter()
        .filter(|body| body.contains("[acceptance-pass #"))
        .count();
    assert_eq!(
        passes, 2,
        "a wrong-token or evidence-free line must not count, so one re-ask is required"
    );
    assert!(bodies.iter().any(|body| body.starts_with("[baseline]\n")));
    assert!(
        bodies
            .iter()
            .any(|body| body.contains("[acceptance-pass #") && body.contains("Baseline rule"))
    );

    let raw = raw_http_get_json(
        harness.address,
        &format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}"),
        &harness.bearer_str,
    )
    .await?;
    assert_eq!(
        raw["acceptanceCriteria"],
        json!([{
            "id": "engine-file",
            "text": "src/engine.rs exists and defines settled()",
            "status": "MET",
            "evidence": "read src/engine.rs: defines settled() returning true"
        }])
    );

    harness.shutdown().await
}

#[tokio::test]
async fn unmet_acceptance_criterion_replans_named_author_then_settles_on_new_pass() -> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}{ACCEPTANCE_HELPERS_PY}{ACCEPTANCE_PLAN_PY}
elif roster_name == "verifier-1":
    tok = acceptance_token()
    if tok is None:
        emit("Ran the checks on src/engine.rs. VERDICT: ACCEPTED")
    elif bump("acceptance") == 1:
        emit("CRITERION engine-file #" + tok + ": unmet - src/engine.rs lacks a doc comment; @worker-1 must add it")
    else:
        emit("CRITERION engine-file #" + tok + ": met - read src/engine.rs: doc comment present")
else:
    emit("Unhandled member: " + roster_name)
"#
    );
    let harness = AutonomousTestHarness::start("acceptance-unmet", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_req = launch_with_criteria(
        &harness.worktree,
        &[("engine-file", "src/engine.rs is documented")],
        None,
    );
    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    let dag_run_id = launched.run.dag_run_id;

    let final_snap = wait_for_driver_stop(&harness, workspace_id, dag_run_id).await?;
    assert_eq!(final_snap.run.state, "SETTLED", "{final_snap:?}");
    assert_eq!(final_snap.acceptance_criteria[0].status, "MET");
    let worker = final_snap
        .members
        .iter()
        .find(|m| m.roster_name == "worker-1")
        .ok_or("missing worker-1")?;
    assert_eq!(worker.turns_used, 2, "the named author runs one fix turn");

    let bodies = read_event_bodies(&harness, workspace_id, dag_run_id).await?;
    assert!(bodies.iter().any(|body| {
        body.starts_with("@worker-1") && body.contains("[acceptance-fix] Acceptance replan #")
    }));
    let passes = bodies
        .iter()
        .filter(|body| body.contains("[acceptance-pass #"))
        .count();
    assert_eq!(passes, 2, "the fix round is followed by a fresh full pass");

    harness.shutdown().await
}

#[tokio::test]
async fn acceptance_criterion_omitted_twice_holds_run_unverified_instead_of_settling() -> TestResult
{
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}{ACCEPTANCE_HELPERS_PY}{ACCEPTANCE_PLAN_PY}
elif roster_name == "verifier-1":
    tok = acceptance_token()
    if tok is None:
        emit("Ran the checks on src/engine.rs. VERDICT: ACCEPTED")
    else:
        emit("CRITERION engine-file #" + tok + ": met - read src/engine.rs: defines settled()")
else:
    emit("Unhandled member: " + roster_name)
"#
    );
    let harness = AutonomousTestHarness::start("acceptance-unobserved", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_req = launch_with_criteria(
        &harness.worktree,
        &[
            ("engine-file", "src/engine.rs exists and defines settled()"),
            ("docs-updated", "README.md documents the engine"),
        ],
        None,
    );
    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    let dag_run_id = launched.run.dag_run_id;

    let final_snap = wait_for_driver_stop(&harness, workspace_id, dag_run_id).await?;
    assert_ne!(final_snap.run.state, "SETTLED", "{final_snap:?}");
    assert_ne!(
        final_snap.terminal_disposition.as_deref(),
        Some("DELIVERED")
    );
    let statuses: Vec<(&str, &str)> = final_snap
        .acceptance_criteria
        .iter()
        .map(|item| (item.id.as_str(), item.status.as_str()))
        .collect();
    assert_eq!(
        statuses,
        vec![("engine-file", "MET"), ("docs-updated", "UNOBSERVED")]
    );

    let bodies = read_event_bodies(&harness, workspace_id, dag_run_id).await?;
    let passes = bodies
        .iter()
        .filter(|body| body.contains("[acceptance-pass #"))
        .count();
    assert_eq!(passes, 2, "an omitted criterion is re-asked exactly once");
    assert!(bodies.iter().any(|body| {
        body.starts_with("[hold]") && body.contains("unverified") && body.contains("`docs-updated`")
    }));

    harness.shutdown().await
}

/// The Coordinator's first turn waits (bounded) until the run has acceptance criteria, so the
/// driver never reaches the acceptance gate before a replay stored them.
const COORDINATOR_WAITS_FOR_CRITERIA_PY: &str = r#"
import time
if roster_name == "coordinator" and attempt == 1:
    for _ in range(200):
        if snap.get("acceptanceCriteria"):
            break
        time.sleep(0.05)
        with urllib.request.urlopen(req, timeout=5) as resp:
            snap = json.loads(resp.read().decode("utf-8"))
"#;

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn launch_replay_stores_missing_request_criteria_and_rejects_a_different_set() -> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}{ACCEPTANCE_HELPERS_PY}{COORDINATOR_WAITS_FOR_CRITERIA_PY}{ACCEPTANCE_PLAN_PY}
elif roster_name == "verifier-1":
    tok = acceptance_token()
    if tok is None:
        emit("Ran the checks on src/engine.rs. VERDICT: ACCEPTED")
    else:
        emit("CRITERION engine-file #" + tok + ": met - read src/engine.rs: defines settled()")
else:
    emit("Unhandled member: " + roster_name)
"#
    );
    let harness = AutonomousTestHarness::start("acceptance-replay", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_path = format!("/v1/workspaces/{workspace_id}/dag-runs/launch");
    let with_criteria = launch_with_criteria(
        &harness.worktree,
        &[("engine-file", "src/engine.rs exists and defines settled()")],
        None,
    );
    // The first launch stores the run but no criteria, which is the durable state a crash
    // between creating the run and declaring its criteria leaves behind.
    let mut without_criteria = with_criteria.clone();
    without_criteria.acceptance_criteria.clear();
    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &without_criteria)
        .await?;
    let dag_run_id = launched.run.dag_run_id;

    let replayed = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &with_criteria)
        .await?;
    assert!(replayed.replayed);
    assert_eq!(replayed.run.dag_run_id, dag_run_id);
    let stored = harness
        .client
        .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
        .await?;
    let stored_ids: Vec<&str> = stored
        .acceptance_criteria
        .iter()
        .map(|item| item.id.as_str())
        .collect();
    assert_eq!(stored_ids, vec!["engine-file"]);

    let mut different = with_criteria.clone();
    different.acceptance_criteria[0].text = "src/engine.rs is documented".to_owned();
    for (label, request) in [
        ("a different criteria set", &different),
        ("no criteria", &without_criteria),
    ] {
        let (status, body) = raw_http_post_json(
            harness.address,
            &launch_path,
            &harness.bearer_str,
            &serde_json::to_value(request)?,
        )
        .await?;
        assert_eq!(status, 409, "replay with {label}: {body}");
        assert_eq!(
            body["code"], "ORCHESTRATION_CONFLICT",
            "replay with {label}"
        );
    }

    let same = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &with_criteria)
        .await?;
    assert!(same.replayed);

    let final_snap = wait_for_driver_stop(&harness, workspace_id, dag_run_id).await?;
    assert_eq!(final_snap.run.state, "SETTLED", "{final_snap:?}");
    assert_eq!(final_snap.acceptance_criteria.len(), 1);
    assert_eq!(final_snap.acceptance_criteria[0].status, "MET");

    harness.shutdown().await
}

#[tokio::test]
async fn coordinator_criteria_that_cannot_be_persisted_hold_the_run() -> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
if roster_name == "coordinator" and attempt == 1:
    emit("""Recruiting one worker and one verifier.

```dag-recruit
{{
  "criteria": [{{ "id": "engine-file", "text": "src/engine.rs exists and defines settled()" }}],
  "members": [
    {{ "rosterName": "worker-1", "role": "worker", "model": "gpt-6.2-astra", "effect": "high", "brief": "OWNED_FILES: `src/engine.rs`\\nImplement engine." }},
    {{ "rosterName": "verifier-1", "role": "verifier", "model": "gpt-6.2-astra", "effect": "high", "brief": "Independently verify engine changes." }}
  ]
}}
```""")
elif roster_name == "worker-1":
    os.makedirs(os.path.join(os.getcwd(), "src"), exist_ok=True)
    with open(os.path.join(os.getcwd(), "src", "engine.rs"), "w", encoding="utf-8") as fh:
        fh.write("pub fn settled() -> bool {{ true }}\n")
    emit("Implemented src/engine.rs.")
elif roster_name == "verifier-1":
    emit("Ran the checks on src/engine.rs. VERDICT: ACCEPTED")
else:
    emit("Unhandled member: " + roster_name)
"#
    );
    let harness = AutonomousTestHarness::start("acceptance-declare-fail", &mock_py, true).await?;
    // Fault injection at the storage boundary: every criterion insert now fails.
    let conn = heterarchy_orchestration_operations::pg_db::Connection::open_postgres(
        harness.runtime.database_url(),
    )?;
    conn.execute_batch(
        "ALTER TABLE ops_dag_run_acceptance_criteria \
         ADD CONSTRAINT test_reject_criteria CHECK (ordinal < 0)",
    )?;
    drop(conn);

    let workspace_id = Uuid::now_v7();
    let launch_req =
        base_launch_request(Uuid::now_v7(), "Build the engine slice", &harness.worktree);
    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    let dag_run_id = launched.run.dag_run_id;

    let final_snap = wait_for_driver_stop(&harness, workspace_id, dag_run_id).await?;
    assert_ne!(final_snap.run.state, "SETTLED", "{final_snap:?}");
    assert!(final_snap.acceptance_criteria.is_empty());
    let bodies = read_event_bodies(&harness, workspace_id, dag_run_id).await?;
    assert!(bodies.iter().any(|body| {
        body.starts_with("[hold]")
            && body.contains("`engine-file`")
            && body.contains("could not be persisted")
    }));

    harness.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn pause_stops_inflight_turn_requeues_member_and_resume_finishes_to_settled() -> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
import time

if roster_name == "coordinator" and attempt == 1:
    emit("""```dag-recruit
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
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    let dag_run_id = launched.run.dag_run_id;

    let worker_marker = harness.state_dir.join("worker_working");
    let wait_working_deadline = Instant::now() + RUN_DEADLINE;
    loop {
        if worker_marker.exists() {
            let snap = harness
                .client
                .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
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

    let paused = harness
        .client
        .pause_autonomous_dag_run(
            &harness.auth,
            workspace_id,
            dag_run_id,
            &PauseAutonomousDagRunRequest {
                request_id: Some(Uuid::now_v7().to_string()),
            },
        )
        .await?;
    assert_eq!(paused.run.state, "ACTIVE");
    assert_eq!(paused.driver_status, "PAUSED");
    let paused_worker = paused
        .members
        .iter()
        .find(|m| m.roster_name == "worker-1")
        .ok_or("missing worker-1 after pause")?;
    assert_eq!(paused_worker.member_state, "WAKE_QUEUED");

    fs::write(harness.state_dir.join("allow_worker_finish"), "go\n")?;
    let resumed = harness
        .client
        .resume_autonomous_dag_run(
            &harness.auth,
            workspace_id,
            dag_run_id,
            &ResumeAutonomousDagRunRequest {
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

    let resume_deadline = Instant::now() + RUN_DEADLINE;
    let final_snap = loop {
        let snap = harness
            .client
            .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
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

    // Resume fails closed with 409 MISSING_EXECUTION_PREFERENCE when a member lacks a bound preference.
    let created = harness
        .client
        .create_dag_run(
            &harness.auth,
            workspace_id,
            &CreateDagRunRequest {
                request_id: Uuid::now_v7().to_string(),
                title: "Missing preference fail-closed test".to_owned(),
                max_members: 3,
                max_spawn_depth: 1,
                max_total_turns: 12,
                required_verifier_quorum: 1,
                baseline_commit_oid: "0123456789abcdef0123456789abcdef01234567".to_owned(),
                baseline_tree_blake3_hex:
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_owned(),
                scope: None,
                excluded_models: Vec::new(),
                staffing_policy: None,
            },
        )
        .await?;
    harness
        .client
        .add_dag_run_member(
            &harness.auth,
            workspace_id,
            created.run.dag_run_id,
            &AddDagRunMemberRequest {
                member_id: Uuid::now_v7().to_string(),
                roster_name: "coordinator".to_owned(),
                role_kind: "COORDINATOR".to_owned(),
                parent_member_id: None,
                workspace_mode: "INHERIT".to_owned(),
                worktree_path: None,
                identity: ExecutionAuthorWire {
                    profile_id: Uuid::now_v7().to_string(),
                    participant_id: Uuid::now_v7().to_string(),
                    principal: PrincipalIdentityWire::from_principal(harness.operator_principal),
                },
            },
        )
        .await?;
    let resume_path = format!(
        "/v1/workspaces/{workspace_id}/dag-runs/{}/resume",
        created.run.dag_run_id
    );
    let (status_pref, err_pref) = raw_http_post_json(
        harness.address,
        &resume_path,
        &harness.bearer_str,
        &serde_json::to_value(&ResumeAutonomousDagRunRequest {
            request_id: Uuid::now_v7().to_string(),
            default_worktree_path: harness.worktree.to_string_lossy().into_owned(),
            approval_mode: Some("workspace-write".to_owned()),
            permissions: None,
            excluded_models: Vec::new(),
            forge_session_id: None,
        })?,
    )
    .await?;
    assert_eq!(status_pref, 409);
    assert_eq!(err_pref["code"], "MISSING_EXECUTION_PREFERENCE");

    harness.shutdown().await
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn live_sse_emits_snapshot_committed_and_dag_run_member_state_changed_while_working()
-> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
import time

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
    assert!(status_line.contains("200"));
    loop {
        let mut header_line = String::new();
        sse_reader.read_line(&mut header_line).await?;
        if header_line == "\r\n" || header_line == "\n" || header_line.is_empty() {
            break;
        }
    }

    let mut launch_req = base_launch_request(
        Uuid::now_v7(),
        "Read-only analysis with live SSE snapshot verification",
        &harness.worktree,
    );
    launch_req.approval_mode = Some("read-only".to_owned());
    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &launch_req)
        .await?;
    let dag_run_id = launched.run.dag_run_id;
    let coord_id = launched.members[0].member_id.to_string();

    let mut saw_snapshot_committed = false;
    let mut saw_member_working_event = false;
    let mut snapshot_resource_id: Option<String> = None;

    let sse_deadline = Instant::now() + Duration::from_secs(10);
    while !(saw_snapshot_committed && saw_member_working_event) {
        let remaining = sse_deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for live WORKING SSE events".into());
        }
        let mut line = String::new();
        let read_bytes = tokio::time::timeout(remaining, sse_reader.read_line(&mut line)).await??;
        if read_bytes == 0 {
            return Err("SSE stream closed unexpectedly".into());
        }
        let Some(payload) = line.trim().strip_prefix("data:") else {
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
            Some("dag_run_member_state_changed")
                if saw_snapshot_committed
                    && value.get("resourceId").and_then(Value::as_str)
                        == Some(coord_id.as_str()) =>
            {
                saw_member_working_event = true;
            }
            _ => {}
        }
    }

    let mid_snap = harness
        .client
        .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
        .await?;
    assert_eq!(mid_snap.members[0].member_state, "WORKING");
    assert_eq!(
        mid_snap.members[0]
            .active_snapshot_id
            .map(|id| id.to_string()),
        snapshot_resource_id
    );

    fs::write(harness.state_dir.join("release_coord"), "go\n")?;
    let settle_deadline = Instant::now() + RUN_DEADLINE;
    loop {
        let snap = harness
            .client
            .get_dag_run_inspection(&harness.auth, workspace_id, dag_run_id)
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
async fn launch_fail_closed_validation_gates_and_manual_3_wave_roster() -> TestResult {
    let mock_py = format!(
        r#"{EMIT_HELPERS_PY}
if roster_name == "coordinator":
    emit("Wave 1 architectural brief ready.\nNO_RECRUITMENT_NEEDED")
elif roster_name.startswith("worker-"):
    emit("Implemented Wave 2 worker slice.")
elif roster_name.startswith("verifier-"):
    emit("Verified Wave 3 slice. VERDICT: ACCEPTED")
else:
    emit("Done.")
"#
    );
    let harness = AutonomousTestHarness::start("launch-gates", &mock_py, true).await?;
    let workspace_id = Uuid::now_v7();
    let launch_path = format!("/v1/workspaces/{workspace_id}/dag-runs/launch");

    let oversized_path = format!("src/{}.rs", "a".repeat(520));
    for write_files in [
        vec!["../escape.rs".to_owned()],
        vec![".git/config".to_owned()],
        vec!["/etc/passwd".to_owned()],
        vec![oversized_path],
        (0..65).map(|idx| format!("src/file_{idx}.rs")).collect(),
    ] {
        let mut req = base_launch_request(Uuid::now_v7(), "Safe prompt", &harness.worktree);
        req.agent_slots = vec![LaunchDagRunAgentSlotWire {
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
        assert_eq!(status, 409);
        assert_eq!(err_json["code"], "UNSAFE_WRITE_FILE_PATH");
    }

    // Legacy "BOARD" executionPlan is completely eradicated and rejected with 422 INVALID_EXECUTION_PLAN.
    let mut bad_plan = base_launch_request(Uuid::now_v7(), "Bad plan", &harness.worktree);
    bad_plan.execution_plan = Some("BOARD".to_owned());
    let (status_plan, err_plan) = raw_http_post_json(
        harness.address,
        &launch_path,
        &harness.bearer_str,
        &serde_json::to_value(&bad_plan)?,
    )
    .await?;
    assert_eq!(status_plan, 422);
    assert_eq!(err_plan["code"], "INVALID_EXECUTION_PLAN");

    let mut bad_staffing = base_launch_request(Uuid::now_v7(), "Bad staffing", &harness.worktree);
    bad_staffing.staffing_policy = Some("HYBRID_UNKNOWN".to_owned());
    let (status_staff, err_staff) = raw_http_post_json(
        harness.address,
        &launch_path,
        &harness.bearer_str,
        &serde_json::to_value(&bad_staffing)?,
    )
    .await?;
    assert_eq!(status_staff, 422);
    assert_eq!(err_staff["code"], "INVALID_STAFFING_POLICY");

    // Acceptance criteria are validated (trim, then bounds) before any run is created.
    let too_many: Vec<Value> = (0..13)
        .map(|idx| json!({ "id": format!("c{idx}"), "text": "cargo test passes" }))
        .collect();
    for criteria in [
        json!([{ "id": "Upper", "text": "cargo test passes" }]),
        json!([{ "id": "ok", "text": "   " }]),
        json!([{ "id": "ok", "text": "line one\nline two" }]),
        json!([{ "id": "ok", "text": "x".repeat(401) }]),
        json!([{ "id": "dup", "text": "a" }, { "id": "dup", "text": "b" }]),
        Value::Array(too_many),
    ] {
        let mut body = serde_json::to_value(base_launch_request(
            Uuid::now_v7(),
            "Criteria prompt",
            &harness.worktree,
        ))?;
        body["acceptanceCriteria"] = criteria;
        let (status, err_json) =
            raw_http_post_json(harness.address, &launch_path, &harness.bearer_str, &body).await?;
        assert_eq!(status, 422, "{err_json}");
        assert_eq!(err_json["code"], "INVALID_ACCEPTANCE_CRITERIA");
    }

    let missing_wt = harness.worktree.join("does-not-exist-on-disk");
    let missing_req = base_launch_request(Uuid::now_v7(), "Missing worktree", &missing_wt);
    let (status_wt, err_wt) = raw_http_post_json(
        harness.address,
        &launch_path,
        &harness.bearer_str,
        &serde_json::to_value(&missing_req)?,
    )
    .await?;
    assert_eq!(status_wt, 409);
    assert_eq!(err_wt["code"], "INVALID_WORKTREE_PATH");

    let runs_after_reject = harness
        .client
        .list_dag_runs(&harness.auth, workspace_id, None)
        .await?;
    assert!(runs_after_reject.runs.is_empty());

    // Valid launch with JSON plan envelope + excluded model rewriting + manual STAGED_DAG_WAVES roster.
    let envelope_prompt = json!({
        "planTitle": "Unwrapped DAG Plan Title",
        "planPrompt": "::browser-complete{title=\"done\"}\n## Goal\nUse Main(gpt-6-astra/high) on `std::fs::read`.\n```rust\nlet x = std::fs::read(p)?;\n// keep Main(gpt-6-astra/high)\n```"
    })
    .to_string();
    let mut manual_req = base_launch_request(Uuid::now_v7(), &envelope_prompt, &harness.worktree);
    manual_req.title = None;
    manual_req.execution_style = Some("STAGED_DAG_WAVES".to_owned());
    manual_req.execution_plan = Some("GRAPH".to_owned());
    manual_req.staffing_policy = Some("MANUAL".to_owned());
    manual_req.count = 3;
    manual_req.coordinator_provider = "claude".to_owned();
    manual_req.coordinator_model_id = "claude-opus-5-5".to_owned();
    manual_req.excluded_models = vec!["gpt".to_owned()];
    manual_req.prior_wave_context =
        Some("Previous wave ran Luna(gpt-6-luna/max) for backend.".to_owned());
    manual_req.agent_slots = vec![
        LaunchDagRunAgentSlotWire {
            role: "WORKER".to_owned(),
            provider: "agy".to_owned(),
            model_id: "gemini-4-carbon".to_owned(),
            effect: "high".to_owned(),
            objective: Some("Implement feature slice".to_owned()),
            allow_subagents: true,
            write_files: vec!["src/lib.rs".to_owned()],
        },
        LaunchDagRunAgentSlotWire {
            role: "COORDINATOR".to_owned(),
            provider: "claude".to_owned(),
            model_id: "claude-opus-5-5".to_owned(),
            effect: "high".to_owned(),
            objective: Some("Coordinate DAG waves".to_owned()),
            allow_subagents: false,
            write_files: Vec::new(),
        },
        LaunchDagRunAgentSlotWire {
            role: "VERIFIER".to_owned(),
            provider: "agy".to_owned(),
            model_id: "gemini-4-hydrogen".to_owned(),
            effect: "high".to_owned(),
            objective: Some("Verify implementation".to_owned()),
            allow_subagents: false,
            write_files: Vec::new(),
        },
    ];

    let launched = harness
        .client
        .launch_autonomous_dag_run(&harness.auth, workspace_id, &manual_req)
        .await?;
    assert_eq!(launched.run.title, "Unwrapped DAG Plan Title");
    assert_eq!(launched.run.execution_plan, "GRAPH");
    assert_eq!(launched.run.staffing_policy, "MANUAL");
    assert_eq!(launched.run.max_spawn_depth, 2);
    assert_eq!(launched.members.len(), 3);

    let events = harness
        .client
        .read_dag_run_events(
            &harness.auth,
            workspace_id,
            launched.run.dag_run_id,
            &ReadDagRunEventsQuery {
                after_seq: None,
                limit: Some(16),
            },
        )
        .await?;
    let initial_body = events
        .events
        .first()
        .map(|ev| ev.body.as_str())
        .ok_or("missing bootstrap event")?;
    assert!(initial_body.contains(MODEL_POLICY_OVERRIDE_MARKER));
    assert!(initial_body.contains("claude-opus-5-5/high"));
    assert!(!initial_body.contains("::browser-complete"));
    assert!(!initial_body.contains("\"planPrompt\""));
    assert!(initial_body.contains("// keep Main(gpt-6-astra/high)"));
    assert!(!initial_body.contains("Luna(gpt-6-luna/max)"));

    let deadline = Instant::now() + RUN_DEADLINE;
    loop {
        let snap = harness
            .client
            .get_dag_run_inspection(&harness.auth, workspace_id, launched.run.dag_run_id)
            .await?;
        if snap.run.state == "SETTLED" && snap.driver_status.as_deref() == Some("IDLE") {
            break;
        }
        assert_ne!(snap.run.state, "ABORTED", "manual run aborted: {snap:?}");
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for manual SETTLED: {snap:?}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }

    harness.shutdown().await
}
