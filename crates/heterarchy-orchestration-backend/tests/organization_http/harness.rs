//! Shared HTTP host for native Organization integration tests: a fake
//! single-node Broker, an isolated Postgres schema, an operator token and a
//! mock provider CLI.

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
    BackendError, DagRunHostOptions, serve_with_runtime_and_dag_run_options,
};
use heterarchy_orchestration_operations::{
    BrokerClusterConfig, ScopeRegistrationCommand, WorkspaceProjectScope,
};
use heterarchy_orchestration_runtime::access::OperatorPolicy;
use heterarchy_orchestration_runtime::execution_supervisor::{
    CommandOverride, LocalProcessRunnerConfig,
};
use heterarchy_orchestration_runtime::{AgentProfileCreateCommand, OrchestrationRuntime};
use heterarchy_orchestration_sessions::{CliEngine, ExecutionPreference};
use hyper::StatusCode;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const READY_DEADLINE: Duration = Duration::from_secs(10);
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
            "heterarchy-organization-{label}-{}-{}",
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

pub(crate) struct TestHost {
    _scratch: NonSsdTempDir,
    pub(crate) worktree: PathBuf,
    _broker: FakeSingleNodeBroker,
    pub(crate) pg_schema: heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema,
    token_runtime: McpTokenRuntime,
    pub(crate) runtime: Arc<OrchestrationRuntime>,
    pub(crate) address: SocketAddr,
    pub(crate) bearer: String,
    cancellation: CancellationToken,
    server: JoinHandle<Result<(), BackendError>>,
}

impl TestHost {
    pub(crate) async fn start(label: &str, mock_cli_py: &str) -> TestResult<Self> {
        Self::start_with_runner(label, mock_cli_py, None, true).await
    }

    /// `runner_addr` routes runner-client calls (governance turns) to a
    /// loopback stub. Without `governance_ticker` every governance step is
    /// one the test drives through `advance`.
    pub(crate) async fn start_with_runner(
        label: &str,
        mock_cli_py: &str,
        runner_addr: Option<SocketAddr>,
        governance_ticker: bool,
    ) -> TestResult<Self> {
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
            McpTokenLabel::new("organization-operator".to_owned())?,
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
            .with_json_stream(true)
            .with_runner_addr(runner_addr);
        let mut dag_run_options = DagRunHostOptions::default()
            .with_worker_bearer_file(worker_bearer_path)
            .with_process_runner_config(runner_cfg);
        if !governance_ticker {
            dag_run_options = dag_run_options.without_org_governance_ticker();
        }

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

    pub(crate) fn issue_non_operator_bearer(&self, label: &str) -> TestResult<String> {
        let issued = self
            .token_runtime
            .client()
            .issue(McpTokenIssueRequest::new(
                McpTokenLabel::new(label.to_owned())?,
                TimestampMillis::new(2_000)?,
            ))?;
        Ok(format!("Bearer {}", issued.reveal().as_str()))
    }

    pub(crate) async fn shutdown(self) -> TestResult {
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

pub(crate) async fn send_json_request(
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

pub(crate) fn create_test_profile(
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

/// Register a fresh ACTIVE Workspace scope, the only place a native
/// Organization may be created.
pub(crate) fn register_test_workspace_scope(runtime: &OrchestrationRuntime) -> TestResult<Uuid> {
    let workspace_id = Uuid::now_v7();
    let scope = WorkspaceProjectScope::new(
        workspace_id,
        Uuid::now_v7(),
        1,
        1,
        format!("file:///workspace-{workspace_id}"),
    )?;
    runtime.register_workspace_scope(&ScopeRegistrationCommand::new(
        Uuid::now_v7(),
        0,
        scope,
        1_000,
    )?)?;
    Ok(workspace_id)
}
