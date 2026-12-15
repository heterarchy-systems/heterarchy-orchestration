use std::collections::VecDeque;
use std::error::Error;
use std::ffi::OsString;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt as _;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use forge_domain::{
    ActivityId, AuthenticatedPrincipal, DagRunId, DirectTokenId, GoalId, WorkspaceId,
};
use heterarchy_orchestration_operations::{
    AddDagRunMemberCommand, AssignmentExecutionSnapshot, CreateDagRunCommand, DagRunCommitOid,
    DagRunEventAuthor, DagRunMemberIdentity, DagRunMemberRecord, DagRunMemberState, DagRunRecord,
    DagRunRoleKind, DagRunState, DagRunTurnOutput, DagRunWorkspaceMode, DagSettledFact,
    EffectFactInput, ExecutionPermissions, ExecutionPlanKind, ExecutionTimeouts, ForgeWorktreeRef,
    LeaseRef, MAX_SNAPSHOT_COALESCED_BYTES, MAX_SNAPSHOT_COALESCED_EVENTS, McpGrant,
    PostDagRunEventCommand, ProcessOwnershipIdentity, RecordDagRunConvergenceCommand,
    RecordDagRunVerdictCommand, ReviewVerdictOutcome, StaffingPolicyKind,
};
use heterarchy_orchestration_sessions::{
    AgentProfileId, AgentProfileRevision, CliEngine, ExecutionPreference, RolePromptDigest,
};
use tokio::sync::Notify;
use uuid::Uuid;

use super::dispatcher::WorkingTurnDropGuard;
use super::*;
use crate::execution_supervisor::{
    CliExecutableResolver, CliExecutionContext, ExecutionRunner, ExecutionSupervisorError,
    OwnershipVerification, SnapshotOutputChunk, SnapshotOutputError, SpawnedProcessHandle,
    TerminationDisposition,
};
use crate::{AgentProfileCreateCommand, OrchestrationRuntime};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TestRuntimeDir(
    PathBuf,
    heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema,
);

impl TestRuntimeDir {
    fn new(label: &str) -> Result<Self, Box<dyn Error>> {
        let base = std::fs::canonicalize(std::env::temp_dir())?;
        let path = base.join(format!("dag-run-disp-{label}-{}", Uuid::now_v7()));
        std::fs::create_dir(&path)?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        Ok(Self(path, pg_schema))
    }

    fn database_url(&self) -> &str {
        self.1.database_url()
    }
}

impl Drop for TestRuntimeDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct TestNonSsdScratch(PathBuf);

impl TestNonSsdScratch {
    fn new(label: &str) -> Result<Self, std::io::Error> {
        let base = std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
            .map(PathBuf::from)
            .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
            .unwrap_or_else(|| PathBuf::from("/var/tmp"));
        let path = base.join(format!("dag-run-disp-{label}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TestNonSsdScratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

enum ScriptedSpawnBehavior {
    Exit(i32),
    ExitWithDiagnostics {
        code: i32,
        text: String,
        diagnostics: String,
    },
    StayRunningTimeout,
    ParkUntilRelease(Arc<std::sync::Condvar>, Arc<Mutex<bool>>, i32),
}

struct ScriptedRunnerInner {
    boot_id: String,
    next_pid: AtomicU32,
    scripted: Mutex<VecDeque<ScriptedSpawnBehavior>>,
    spawn_observed: Mutex<Vec<(AssignmentExecutionSnapshot, CliExecutionContext)>>,
    captured_outputs: Mutex<std::collections::BTreeMap<Uuid, (String, String)>>,
    spawn_notify: Notify,
}

#[derive(Clone)]
struct ScriptedRunner(Arc<ScriptedRunnerInner>);

impl ScriptedRunner {
    fn new() -> Self {
        Self(Arc::new(ScriptedRunnerInner {
            boot_id: "boot-dag-run-test-v1".to_owned(),
            next_pid: AtomicU32::new(10_000),
            scripted: Mutex::new(VecDeque::new()),
            spawn_observed: Mutex::new(Vec::new()),
            captured_outputs: Mutex::new(std::collections::BTreeMap::new()),
            spawn_notify: Notify::new(),
        }))
    }

    fn push_exit(&self, code: i32) -> TestResult {
        self.0
            .scripted
            .lock()
            .map_err(|_| "scripted lock")?
            .push_back(ScriptedSpawnBehavior::Exit(code));
        Ok(())
    }

    fn push_exit_with_diagnostics(
        &self,
        code: i32,
        text: impl Into<String>,
        diagnostics: impl Into<String>,
    ) -> TestResult {
        self.0
            .scripted
            .lock()
            .map_err(|_| "scripted lock")?
            .push_back(ScriptedSpawnBehavior::ExitWithDiagnostics {
                code,
                text: text.into(),
                diagnostics: diagnostics.into(),
            });
        Ok(())
    }

    fn push_timeout(&self) -> TestResult {
        self.0
            .scripted
            .lock()
            .map_err(|_| "scripted lock")?
            .push_back(ScriptedSpawnBehavior::StayRunningTimeout);
        Ok(())
    }

    fn push_parked(
        &self,
        cvar: Arc<std::sync::Condvar>,
        released: Arc<Mutex<bool>>,
        code: i32,
    ) -> TestResult {
        self.0
            .scripted
            .lock()
            .map_err(|_| "scripted lock")?
            .push_back(ScriptedSpawnBehavior::ParkUntilRelease(
                cvar, released, code,
            ));
        Ok(())
    }

    fn recorded_snapshots(&self) -> TestResult<Vec<AssignmentExecutionSnapshot>> {
        Ok(self
            .0
            .spawn_observed
            .lock()
            .map_err(|_| "snapshots lock")?
            .iter()
            .map(|(snap, _)| snap.clone())
            .collect())
    }

    fn recorded_invocations(
        &self,
    ) -> TestResult<Vec<(AssignmentExecutionSnapshot, CliExecutionContext)>> {
        Ok(self
            .0
            .spawn_observed
            .lock()
            .map_err(|_| "snapshots lock")?
            .clone())
    }
}

impl ExecutionRunner for ScriptedRunner {
    fn current_boot_id(&self) -> Result<String, ExecutionSupervisorError> {
        Ok(self.0.boot_id.clone())
    }

    fn spawn_prepared(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
    ) -> Result<SpawnedProcessHandle, ExecutionSupervisorError> {
        self.spawn_prepared_with_context(snapshot, &CliExecutionContext::default())
    }

    fn spawn_prepared_with_context(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
    ) -> Result<SpawnedProcessHandle, ExecutionSupervisorError> {
        self.0
            .spawn_observed
            .lock()
            .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?
            .push((snapshot.clone(), context.clone()));
        self.0.spawn_notify.notify_waiters();

        let behavior = self
            .0
            .scripted
            .lock()
            .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?
            .pop_front()
            .unwrap_or(ScriptedSpawnBehavior::Exit(0));

        let pid = self.0.next_pid.fetch_add(1, Ordering::Relaxed);
        let ownership =
            ProcessOwnershipIdentity::new(pid, pid, format!("start-{pid}"), self.0.boot_id.clone())
                .map_err(ExecutionSupervisorError::invalid_ownership_identity)?;

        let raw_code = match behavior {
            ScriptedSpawnBehavior::Exit(code) => Some(code),
            ScriptedSpawnBehavior::ExitWithDiagnostics {
                code,
                text,
                diagnostics,
            } => {
                self.0
                    .captured_outputs
                    .lock()
                    .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?
                    .insert(snapshot.snapshot_id(), (text, diagnostics));
                Some(code)
            }
            ScriptedSpawnBehavior::StayRunningTimeout => None,
            ScriptedSpawnBehavior::ParkUntilRelease(cvar, released, code) => {
                let mut guard = released
                    .lock()
                    .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?;
                while !*guard {
                    guard = cvar
                        .wait(guard)
                        .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?;
                }
                Some(code)
            }
        };
        let status = raw_code.map(|code| ExitStatus::from_raw((code & 0xff) << 8));
        Ok(SpawnedProcessHandle::unpinned(ownership, status))
    }

    fn verify_ownership(
        &self,
        _ownership: &ProcessOwnershipIdentity,
    ) -> Result<OwnershipVerification, ExecutionSupervisorError> {
        Ok(OwnershipVerification::ProcessAbsent)
    }

    fn terminate_owned_group(
        &self,
        _handle: &mut SpawnedProcessHandle,
        _grace_period: Duration,
    ) -> Result<TerminationDisposition, ExecutionSupervisorError> {
        Ok(TerminationDisposition::AlreadyExited)
    }

    fn read_captured_snapshot_output(
        &self,
        snapshot_id: Uuid,
        _attempt_key: heterarchy_orchestration_operations::ExecutionAttemptKey,
        from_offset: u64,
    ) -> Result<Option<SnapshotOutputChunk>, SnapshotOutputError> {
        if from_offset > 0 {
            return Ok(None);
        }
        let guard = self
            .0
            .captured_outputs
            .lock()
            .map_err(|_| SnapshotOutputError::LockPoisoned)?;
        Ok(guard.get(&snapshot_id).map(|(text, diagnostics)| {
            SnapshotOutputChunk::closed_for_test(snapshot_id, text.clone(), diagnostics.clone())
        }))
    }
}

fn valid_worktree() -> TestResult<ForgeWorktreeRef> {
    let manifest_dir = std::fs::canonicalize(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?;
    Ok(ForgeWorktreeRef::new(manifest_dir)?)
}

fn create_active_profile(
    runtime: &OrchestrationRuntime,
    seed: u128,
    name: &str,
    engine: CliEngine,
    model: &str,
) -> TestResult<(AgentProfileId, AgentProfileRevision)> {
    let digest = RolePromptDigest::new([0x5A; 32])?;
    let pref = ExecutionPreference::new(
        engine,
        model.to_owned(),
        Some("high".to_owned()),
        vec!["rust".to_owned()],
        Some(digest),
    )?;
    let created = runtime.create_agent_profile_with_execution_preference(
        AgentProfileCreateCommand {
            request_id: Uuid::from_u128(seed),
            stable_name: name.to_owned(),
            display_name: format!("Agent {name}"),
            preferred_model: Some(model.to_owned()),
            preferred_reasoning: Some("high".to_owned()),
            persona_skill_id: None,
            base_capabilities: vec!["rust".to_owned()],
            created_at_ms: 10,
        },
        Some(pref),
    )?;
    Ok((
        AgentProfileId::from_uuid(created.profile.profile_id)?,
        AgentProfileRevision::new(created.profile.revision)?,
    ))
}

fn member_identity(profile_id: AgentProfileId, seed: u128) -> TestResult<DagRunMemberIdentity> {
    Ok(DagRunMemberIdentity::new(
        profile_id,
        Uuid::from_u128(seed),
        AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(seed + 1))),
    )?)
}

fn sample_dispatch_request(
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
    dispatched_at_ms: i64,
) -> TestResult<DagRunDispatchTurnRequest> {
    Ok(DagRunDispatchTurnRequest {
        snapshot_request_id: Uuid::now_v7(),
        snapshot_id: Uuid::now_v7(),
        workspace_id,
        dag_run_id,
        member_id,
        activity_id: ActivityId::from_uuid(Uuid::from_u128(0xAA01)),
        default_worktree: valid_worktree()?,
        lease: LeaseRef::new(Uuid::from_u128(0xAA02), 1, 900_000)?,
        mcp_grant: Some(McpGrant::new(
            DirectTokenId::from_uuid(Uuid::from_u128(0xAA03)),
            10,
            900_000,
        )?),
        permissions: ExecutionPermissions::new(true, true, false),
        timeouts: ExecutionTimeouts::new(2_000, 10_000, 500)?,
        dispatched_at_ms,
        clean_exit_output: None,
        allow_subagents: false,
        mcp_servers: Vec::new(),
    })
}

fn setup_dag_run_with_coordinator(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
) -> TestResult<(DagRunRecord, DagRunMemberRecord)> {
    let run = runtime
        .create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::now_v7(),
            workspace_id,
            title: "DAG Run Dispatcher Test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 12,
            max_spawn_depth: 2,
            max_total_turns: 500,
            required_verifier_quorum: 1,
            excluded_models: std::collections::BTreeSet::new(),
            baseline_commit_oid: DagRunCommitOid::new("0123456789abcdef0123456789abcdef01234567")?,
            baseline_tree_blake3: [0x11; 32],
            created_at_ms: 100,
        })?
        .map_err(|e| format!("create_dag_run: {e}"))?;
    let (coord_profile, _) = create_active_profile(
        runtime,
        0x1001,
        "coord-prof",
        CliEngine::Codex,
        "gpt-6-astra",
    )?;
    let coordinator = runtime
        .add_dag_run_member(&AddDagRunMemberCommand {
            member_id: Uuid::from_u128(0x2001),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            roster_name: "coordinator".to_owned(),
            role_kind: DagRunRoleKind::Coordinator,
            parent_member_id: None,
            workspace_mode: DagRunWorkspaceMode::Inherit,
            worktree_path: None,
            identity: member_identity(coord_profile, 0x3001)?,
            added_at_ms: 110,
        })?
        .map_err(|e| format!("add coordinator: {e}"))?;
    Ok((run, coordinator))
}

#[tokio::test]
async fn single_flight_coalescing_caps_32_events_and_64_kib_and_requeues_remainder() -> TestResult {
    let dir = TestRuntimeDir::new("coalesce")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7001));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;

    let (worker_profile, _) = create_active_profile(
        &runtime,
        0x1002,
        "worker-prof",
        CliEngine::Codex,
        "gpt-6-luna",
    )?;
    let worker = runtime
        .add_dag_run_member(&AddDagRunMemberCommand {
            member_id: Uuid::from_u128(0x2002),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            roster_name: "worker-alpha".to_owned(),
            role_kind: DagRunRoleKind::Worker,
            parent_member_id: Some(coordinator.member_id()),
            workspace_mode: DagRunWorkspaceMode::Share,
            worktree_path: Some(valid_worktree()?),
            identity: member_identity(worker_profile, 0x3010)?,
            added_at_ms: 120,
        })?
        .map_err(|e| format!("add worker: {e}"))?;

    for idx in 0..35_u32 {
        runtime
            .post_dag_run_event(&PostDagRunEventCommand {
                event_id: Uuid::now_v7(),
                workspace_id,
                dag_run_id: run.dag_run_id(),
                author: DagRunEventAuthor::Member(coordinator.member_id()),
                body: format!("@worker-alpha item #{idx}"),
                created_at_ms: 200 + i64::from(idx),
            })?
            .map_err(|e| format!("post event {idx}: {e}"))?;
    }

    let dispatcher = runtime.dag_run_dispatcher(ScriptedRunner::new());
    let first_turn = dispatcher
        .dispatch_member_turn(sample_dispatch_request(
            workspace_id,
            run.dag_run_id(),
            worker.member_id(),
            300,
        )?)
        .await?;

    assert_eq!(
        first_turn.claimed_batch.events().len(),
        MAX_SNAPSHOT_COALESCED_EVENTS
    );
    assert!(first_turn.claimed_batch.total_body_bytes() <= MAX_SNAPSHOT_COALESCED_BYTES);
    assert_eq!(first_turn.claimed_batch.committed_seen_seq(), 0);
    assert_eq!(first_turn.claimed_batch.inflight_target_seq(), 32);
    let post_first = first_turn.disposition.member();
    assert_eq!(post_first.committed_seen_seq(), 32);
    assert_eq!(post_first.member_state(), DagRunMemberState::WakeQueued);

    let second_turn = dispatcher
        .dispatch_member_turn(sample_dispatch_request(
            workspace_id,
            run.dag_run_id(),
            worker.member_id(),
            400,
        )?)
        .await?;
    assert_eq!(second_turn.claimed_batch.events().len(), 3);
    assert_eq!(second_turn.claimed_batch.committed_seen_seq(), 32);
    assert_eq!(second_turn.claimed_batch.inflight_target_seq(), 35);
    assert_eq!(second_turn.disposition.member().committed_seen_seq(), 35);
    assert_eq!(
        second_turn.disposition.member().member_state(),
        DagRunMemberState::Waiting
    );
    Ok(())
}

#[tokio::test]
async fn dispatcher_wires_event_delta_and_metadata_into_cli_context() -> TestResult {
    let dir = TestRuntimeDir::new("cli-ctx-wiring")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7010));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0xD100,
            name: "ctx-worker",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;

    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@ctx-worker -c model_reasoning_effort=\"low\" implement slice",
        150,
    )?;

    let runner = ScriptedRunner::new();
    runner.push_exit(0)?;
    let backend_addr: SocketAddr = "127.0.0.1:8798".parse()?;
    let bearer_scratch = TestNonSsdScratch::new("disp-bearer")?;
    let bearer_file = bearer_scratch.0.join("worker.bearer");
    std::fs::write(&bearer_file, "tok-secret-never-logged")?;
    let dispatcher = runtime
        .dag_run_dispatcher(runner.clone())
        .with_orchestration_backend_addr(backend_addr)?
        .with_optional_worker_bearer_file(None)?
        .with_worker_bearer_file(bearer_file.clone())?;
    assert_eq!(dispatcher.worker_bearer_file(), Some(bearer_file.as_path()));
    assert!(!format!("{dispatcher:?}").contains(&bearer_file.display().to_string()));

    let outcome = dispatcher
        .dispatch_member_turn(sample_dispatch_request(
            workspace_id,
            run.dag_run_id(),
            worker.member_id(),
            200,
        )?)
        .await?;
    assert_eq!(outcome.claimed_batch.events().len(), 1);

    let recorded = runner.recorded_invocations()?;
    assert_eq!(recorded.len(), 1);
    let (snapshot, context) = &recorded[0];
    assert_eq!(context.workspace_id(), Some(workspace_id));
    assert_eq!(context.dag_run_id(), Some(run.dag_run_id()));
    assert_eq!(context.dag_member_id(), Some(worker.member_id()));
    assert_eq!(context.orchestration_backend_addr(), Some(backend_addr));
    assert_eq!(context.bearer_file(), Some(bearer_file.as_path()));
    let prompt = context.prompt().ok_or("expected formatted turn prompt")?;
    assert!(prompt.contains("@ctx-worker"));
    assert!(prompt.contains("seq=0..=1"));
    assert!(prompt.contains("[#1 @coordinator"));
    assert!(prompt.contains("-c model_reasoning_effort=\"low\" implement slice"));
    assert!(prompt.contains("## Turn Output Contract"));

    verify_dispatched_codex_plan(
        snapshot,
        context,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
        &bearer_file,
        prompt,
    )
}

fn verify_dispatched_codex_plan(
    snapshot: &AssignmentExecutionSnapshot,
    context: &CliExecutionContext,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
    bearer_file: &std::path::Path,
    prompt: &str,
) -> TestResult {
    let resolver = CliExecutableResolver::new().with_codex_binary("/usr/local/bin/codex");
    let plan = resolver.resolve_with_env_and_context(
        snapshot,
        [
            ("PATH", "/usr/bin:/bin"),
            ("OPENAI_API_KEY", "sk-must-be-scrubbed"),
        ],
        context,
    )?;
    assert!(!plan.env().contains_key("OPENAI_API_KEY"));
    assert_eq!(
        plan.env().get("HETERARCHY_WORKSPACE_ID"),
        Some(&OsString::from(workspace_id.to_string()))
    );
    assert_eq!(
        plan.env().get("HETERARCHY_DAG_RUN_ID"),
        Some(&OsString::from(dag_run_id.to_string()))
    );
    assert_eq!(
        plan.env().get("HETERARCHY_DAG_MEMBER_ID"),
        Some(&OsString::from(member_id.to_string()))
    );
    assert_eq!(
        plan.env().get("HETERARCHY_ORCHESTRATION_BACKEND_ADDR"),
        Some(&OsString::from("127.0.0.1:8798"))
    );
    assert_eq!(
        plan.env().get("HETERARCHY_ORCHESTRATION_BEARER_FILE"),
        Some(&bearer_file.as_os_str().to_os_string())
    );
    let mut expected_codex_args = vec![
        OsString::from("exec"),
        OsString::from("--skip-git-repo-check"),
        OsString::from("--ephemeral"),
        OsString::from("-m"),
        OsString::from("gpt-6-luna"),
        OsString::from("-c"),
        OsString::from("model_reasoning_effort=\"high\""),
        OsString::from("-c"),
        OsString::from("model_provider=\"openai\""),
        OsString::from("-c"),
        OsString::from("openai_base_url=\"\""),
        OsString::from("-c"),
        OsString::from("notify=[]"),
        OsString::from("-c"),
        OsString::from("features.hooks=false"),
        OsString::from("-c"),
        OsString::from("features.plugin_hooks=false"),
        OsString::from("-c"),
        OsString::from("features.computer_use=false"),
        OsString::from("-c"),
        OsString::from("features.browser_use=false"),
        OsString::from("-c"),
        OsString::from("features.apps=false"),
        OsString::from("-c"),
        OsString::from("agents.enabled=false"),
        OsString::from("-c"),
        OsString::from("mcp_servers={}"),
        OsString::from("-c"),
        OsString::from("web_search=\"disabled\""),
        OsString::from("--approve-for-me"),
    ];
    if std::path::Path::new(crate::execution_supervisor::FORBIDDEN_SSD_BUILD_PREFIX).is_dir() {
        expected_codex_args.push(OsString::from("--add-dir"));
        expected_codex_args.push(OsString::from(
            crate::execution_supervisor::FORBIDDEN_SSD_BUILD_PREFIX,
        ));
    }
    expected_codex_args.push(OsString::from("--"));
    expected_codex_args.push(OsString::from(prompt));
    assert_eq!(plan.args(), expected_codex_args.as_slice());
    Ok(())
}

#[tokio::test]
async fn agy_verifier_dispatch_snapshot_guards_flag_like_prompt_with_double_dash() -> TestResult {
    let dir = TestRuntimeDir::new("agy-cli-guard")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7011));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let dispatcher = runtime.dag_run_dispatcher(ScriptedRunner::new());
    let agy_member = add_inherit_verifier(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        0xD500,
        "agy-verifier",
        210,
    )?;
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@agy-verifier audit",
        215,
    )?;

    let agy_req =
        sample_dispatch_request(workspace_id, run.dag_run_id(), agy_member.member_id(), 220)?;
    let (_, agy_snapshot) = dispatcher.claim_and_seal_snapshot(&agy_req)?;
    let flag_like_ctx = CliExecutionContext::new()
        .with_prompt("--dangerously-skip-permissions")?
        .with_workspace_id(workspace_id)?;
    let agy_resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");
    let agy_plan = agy_resolver.resolve_with_env_and_context(
        &agy_snapshot,
        [("PATH", "/usr/bin:/bin")],
        &flag_like_ctx,
    )?;
    let expected_read_only_settings = serde_json::json!({
        "permissions": {
            "deny": [
                "write_file(*)",
                "download_url(*)",
                "execute_url(*)",
                "unsandboxed(*)",
                "mcp(*)"
            ],
            "allow": [
                "command(ls)",
                "command(find)",
                "command(rg)",
                "command(grep)",
                "command(cat)",
                "command(head)",
                "command(tail)",
                "command(wc)",
                "command(tree)",
                "command(pwd)",
                "command(git status)",
                "command(git log)",
                "command(git diff)",
                "command(git show)",
                "command(git branch)",
                "command(codegraph *)",
                "command(.codex/rust-ssd *)",
                "command(cargo test*)",
                "command(cargo check*)",
                "command(cargo clippy*)",
                "command(npm test*)",
                "command(npm run *)",
                "command(uv run pytest*)",
                "command(python3 *)"
            ]
        }
    })
    .to_string();
    assert_eq!(
        agy_plan.args(),
        &[
            OsString::from("--disable-slash-commands"),
            OsString::from("--model"),
            OsString::from("claude-opus-5-5"),
            OsString::from("--effort"),
            OsString::from("high"),
            OsString::from("--sandbox"),
            OsString::from("--settings"),
            OsString::from(expected_read_only_settings),
            OsString::from("--print=--dangerously-skip-permissions"),
        ]
    );
    Ok(())
}

struct ShareWorkerSeed<'a> {
    seed: u128,
    name: &'a str,
    engine: CliEngine,
    model: &'a str,
    added_at_ms: i64,
}

fn add_share_worker(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    parent_id: Uuid,
    spec: &ShareWorkerSeed<'_>,
) -> TestResult<(DagRunMemberRecord, AgentProfileId, AgentProfileRevision)> {
    let (prof_id, rev) =
        create_active_profile(runtime, spec.seed, spec.name, spec.engine, spec.model)?;
    let member = runtime
        .add_dag_run_member(&AddDagRunMemberCommand {
            member_id: Uuid::from_u128(spec.seed + 0x0100),
            workspace_id,
            dag_run_id,
            roster_name: spec.name.to_owned(),
            role_kind: DagRunRoleKind::Worker,
            parent_member_id: Some(parent_id),
            workspace_mode: DagRunWorkspaceMode::Share,
            worktree_path: Some(valid_worktree()?),
            identity: member_identity(prof_id, spec.seed + 0x0200)?,
            added_at_ms: spec.added_at_ms,
        })?
        .map_err(|e| format!("add worker {}: {e}", spec.name))?;
    Ok((member, prof_id, rev))
}

fn add_inherit_verifier(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    seed: u128,
    name: &str,
    added_at_ms: i64,
) -> TestResult<DagRunMemberRecord> {
    let (prof_id, _) = create_active_profile(
        runtime,
        seed,
        name,
        CliEngine::Agy,
        "claude-opus-5-5-medium",
    )?;
    Ok(runtime
        .add_dag_run_member(&AddDagRunMemberCommand {
            member_id: Uuid::from_u128(seed + 0x0100),
            workspace_id,
            dag_run_id,
            roster_name: name.to_owned(),
            role_kind: DagRunRoleKind::Verifier,
            parent_member_id: None,
            workspace_mode: DagRunWorkspaceMode::Inherit,
            worktree_path: None,
            identity: member_identity(prof_id, seed + 0x0200)?,
            added_at_ms,
        })?
        .map_err(|e| format!("add verifier {name}: {e}"))?)
}

fn post_run_event(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    author_member_id: Uuid,
    body: &str,
    created_at_ms: i64,
) -> TestResult {
    runtime
        .post_dag_run_event(&PostDagRunEventCommand {
            event_id: Uuid::now_v7(),
            workspace_id,
            dag_run_id,
            author: DagRunEventAuthor::Member(author_member_id),
            body: body.to_owned(),
            created_at_ms,
        })?
        .map_err(|e| format!("post_dag_run_event: {e}"))?;
    Ok(())
}

fn seed_queued_parent_workers(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    run: &DagRunRecord,
    coordinator_id: Uuid,
    count: u128,
) -> TestResult<Vec<Uuid>> {
    let mut parent_ids = Vec::new();
    for idx in 0..count {
        let name = format!("parent-worker-{idx}");
        let (member, _, _) = add_share_worker(
            runtime,
            workspace_id,
            run.dag_run_id(),
            coordinator_id,
            &ShareWorkerSeed {
                seed: 0x4100 + idx * 0x1000,
                name: &name,
                engine: CliEngine::Codex,
                model: "gpt-6-luna",
                added_at_ms: 130,
            },
        )?;
        assert!(member_requires_parent_spawner_slot(run, &member));
        post_run_event(
            runtime,
            workspace_id,
            run.dag_run_id(),
            coordinator_id,
            &format!("@{name} go"),
            140 + i64::try_from(idx)?,
        )?;
        parent_ids.push(member.member_id());
    }
    Ok(parent_ids)
}

#[tokio::test]
async fn parent_slot_headroom_reserves_two_slots_for_leaf_helpers_and_verifiers() -> TestResult {
    let dir = TestRuntimeDir::new("headroom")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7002));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;

    let runner = ScriptedRunner::new();
    let parent_cvar = Arc::new(std::sync::Condvar::new());
    let parent_released = Arc::new(Mutex::new(false));
    for _ in 0..MAX_SPAWNING_PARENT_SLOTS {
        runner.push_parked(Arc::clone(&parent_cvar), Arc::clone(&parent_released), 0)?;
    }
    runner.push_exit(0)?;
    runner.push_exit(0)?;

    let parent_ids =
        seed_queued_parent_workers(&runtime, workspace_id, &run, coordinator.member_id(), 7)?;

    let verifier = add_inherit_verifier(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        0xE000,
        "verifier-one",
        150,
    )?;
    assert!(!member_requires_parent_spawner_slot(&run, &verifier));
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@verifier-one audit",
        160,
    )?;

    let dispatcher = runtime.dag_run_dispatcher(runner);
    assert_eq!(
        dispatcher.available_total_slots(),
        DEFAULT_DAG_RUN_SUPERVISION_SLOTS
    );
    assert_eq!(
        dispatcher.available_leaf_headroom_slots(),
        MIN_LEAF_HEADROOM_SLOTS
    );
    let mut parent_handles = Vec::new();
    for &pid in &parent_ids {
        let d = dispatcher.clone();
        let req = sample_dispatch_request(workspace_id, run.dag_run_id(), pid, 200)?;
        parent_handles.push(tokio::spawn(
            async move { d.dispatch_member_turn(req).await },
        ));
    }

    tokio::time::timeout(Duration::from_secs(3), async {
        while dispatcher.available_parent_spawner_slots() > 0
            || dispatcher.available_total_slots() != MIN_LEAF_HEADROOM_SLOTS
            || dispatcher.available_leaf_headroom_slots() != MIN_LEAF_HEADROOM_SLOTS
        {
            tokio::task::yield_now().await;
        }
    })
    .await?;

    let verifier_outcome = tokio::time::timeout(
        Duration::from_secs(3),
        dispatcher.dispatch_member_turn(sample_dispatch_request(
            workspace_id,
            run.dag_run_id(),
            verifier.member_id(),
            250,
        )?),
    )
    .await??;
    assert!(!verifier_outcome.used_parent_spawner_slot);
    assert!(
        !verifier_outcome
            .committed_snapshot
            .permissions()
            .allow_workspace_write()
    );

    *parent_released.lock().map_err(|_| "release lock")? = true;
    parent_cvar.notify_all();
    for handle in parent_handles {
        let res = handle.await??;
        assert!(res.used_parent_spawner_slot);
    }
    Ok(())
}

async fn dispatch_turn_at(
    dispatcher: &DagRunRuntimeDispatcher<ScriptedRunner>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
    at_ms: i64,
) -> TestResult<DagRunDispatchedTurnOutcome> {
    Ok(dispatcher
        .dispatch_member_turn(sample_dispatch_request(
            workspace_id,
            dag_run_id,
            member_id,
            at_ms,
        )?)
        .await?)
}

fn assert_crash_and_quota_state(
    crashed: &DagRunTurnDisposition,
    quota_hit: &DagRunTurnDisposition,
) {
    assert!(matches!(
        crashed,
        DagRunTurnDisposition::TransientFailed {
            exit_code: Some(1),
            ..
        }
    ));
    assert_eq!(crashed.member().committed_seen_seq(), 0);
    assert_eq!(
        crashed.member().member_state(),
        DagRunMemberState::WakeQueued
    );
    assert_eq!(quota_hit.member().committed_seen_seq(), 0);
    assert_eq!(
        quota_hit.member().member_state(),
        DagRunMemberState::SuspendedQuota
    );
}

fn assert_quota_recovery(
    recovered: &DagRunDispatchedTurnOutcome,
    quota_hit: &DagRunDispatchedTurnOutcome,
    runner: &ScriptedRunner,
) -> TestResult {
    assert_eq!(recovered.claimed_batch.events().len(), 2);
    assert_eq!(
        recovered.committed_snapshot.resolved_engine(),
        CliEngine::Codex
    );
    assert_eq!(recovered.committed_snapshot.resolved_model(), "gpt-6-luna");
    assert!(
        recovered.committed_snapshot.attempt_key().attempt()
            > quota_hit.committed_snapshot.attempt_key().attempt()
    );
    assert_ne!(
        recovered.committed_snapshot.snapshot_id(),
        quota_hit.committed_snapshot.snapshot_id()
    );
    assert_eq!(recovered.disposition.member().committed_seen_seq(), 2);
    assert_eq!(runner.recorded_snapshots()?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn crash_watermark_preservation_and_attempt_boundary_quota_failover_lose_zero_events()
-> TestResult {
    let dir = TestRuntimeDir::new("crash-quota")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7003));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let run_id = run.dag_run_id();
    let (worker, worker_prof, initial_rev) = add_share_worker(
        &runtime,
        workspace_id,
        run_id,
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0x7100,
            name: "author-one",
            engine: CliEngine::Agy,
            model: "gemini-4-carbon",
            added_at_ms: 120,
        },
    )?;
    for seq_idx in 1..=2_i64 {
        post_run_event(
            &runtime,
            workspace_id,
            run_id,
            coordinator.member_id(),
            &format!("@author-one instruction {seq_idx}"),
            150 + seq_idx,
        )?;
    }

    let runner = ScriptedRunner::new();
    runner.push_exit(1)?;
    runner.push_exit(DEFAULT_QUOTA_EXIT_CODE)?;
    runner.push_exit(0)?;
    let dispatcher = runtime.dag_run_dispatcher(runner.clone());
    let fallback_pref = ExecutionPreference::new(
        CliEngine::Codex,
        "gpt-6-luna".to_owned(),
        Some("max".to_owned()),
        vec!["rust".to_owned()],
        Some(RolePromptDigest::new([0x5A; 32])?),
    )?;
    let rejected_before_quota =
        dispatcher.switch_member_model_and_requeue(&SwitchDagRunMemberModelCommand {
            workspace_id,
            dag_run_id: run_id,
            member_id: worker.member_id(),
            target: DagRunModelSwitchTarget::UpdateProfilePreference {
                request_id: Uuid::from_u128(0x7201),
                profile_id: worker_prof,
                expected_profile_revision: initial_rev,
                new_preference: fallback_pref.clone(),
            },
            updated_at_ms: 190,
        });
    assert!(matches!(
        rejected_before_quota,
        Err(DagRunDispatchError::DagRun(
            heterarchy_orchestration_operations::DagRunError::InvalidStateTransition(_)
        ))
    ));
    let unchanged_profile = runtime
        .profile_catalog_guard()?
        .resolve(worker_prof)?
        .ok_or("worker profile disappeared")?;
    assert_eq!(unchanged_profile.revision(), initial_rev);

    let crashed =
        dispatch_turn_at(&dispatcher, workspace_id, run_id, worker.member_id(), 200).await?;

    let quota_hit =
        dispatch_turn_at(&dispatcher, workspace_id, run_id, worker.member_id(), 250).await?;
    assert_crash_and_quota_state(&crashed.disposition, &quota_hit.disposition);

    let switch_command = SwitchDagRunMemberModelCommand {
        workspace_id,
        dag_run_id: run_id,
        member_id: worker.member_id(),
        target: DagRunModelSwitchTarget::UpdateProfilePreference {
            request_id: Uuid::now_v7(),
            profile_id: worker_prof,
            expected_profile_revision: initial_rev,
            new_preference: fallback_pref,
        },
        updated_at_ms: 300,
    };
    let switched = dispatcher.switch_member_model_and_requeue(&switch_command)?;
    assert_eq!(
        switched.member.member_state(),
        DagRunMemberState::WakeQueued
    );
    assert_eq!(switched.member.committed_seen_seq(), 0);
    let replayed_switch = dispatcher.switch_member_model_and_requeue(&switch_command)?;
    assert_eq!(replayed_switch.member, switched.member);
    assert_eq!(replayed_switch.profile_revision, switched.profile_revision);

    let recovered =
        dispatch_turn_at(&dispatcher, workspace_id, run_id, worker.member_id(), 350).await?;
    assert_quota_recovery(&recovered, &quota_hit, &runner)?;
    Ok(())
}

fn seed_candidate_ready_run_with_accepted_verdict(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    tree_digest: [u8; 32],
    diff_digest: [u8; 32],
) -> TestResult<Uuid> {
    let (run, coordinator) = setup_dag_run_with_coordinator(runtime, workspace_id)?;
    let _author = add_share_worker(
        runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0xA100,
            name: "author",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;
    let verifier = add_inherit_verifier(
        runtime,
        workspace_id,
        run.dag_run_id(),
        0xA500,
        "verifier",
        125,
    )?;
    runtime
        .record_dag_run_convergence_candidate(&RecordDagRunConvergenceCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            converged_commit_oid: DagRunCommitOid::new("fedcba9876543210fedcba9876543210fedcba98")?,
            converged_tree_blake3: tree_digest,
            converged_diff_digest: diff_digest,
            recorded_at_ms: 200,
        })?
        .map_err(|e| format!("record candidate: {e}"))?;
    runtime
        .record_dag_run_verdict(&RecordDagRunVerdictCommand {
            request_id: Uuid::now_v7(),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            panel_id: None,
            verifier_member_id: verifier.member_id(),
            outcome: ReviewVerdictOutcome::Accepted,
            reviewed_diff_digest: diff_digest,
            rationale: "All checks green; diff matches converged digest.".to_owned(),
            recorded_at_ms: 220,
        })?
        .map_err(|e| format!("record verdict: {e}"))?;
    Ok(run.dag_run_id())
}

#[test]
fn autonomy_outbox_bridge_consumes_dag_run_settled_kind_6_alongside_dag_settled_kind_5()
-> TestResult {
    assert_eq!(
        AutonomyOutboxFactKind::from_raw_kind(DAG_SETTLED_KIND)?,
        AutonomyOutboxFactKind::DagSettled
    );
    assert_eq!(
        AutonomyOutboxFactKind::from_raw_kind(DAG_RUN_SETTLED_KIND)?,
        AutonomyOutboxFactKind::DagRunSettled
    );

    let dir = TestRuntimeDir::new("outbox-bridge")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7006));
    let tree_digest = [0x44; 32];
    let diff_digest = [0x55; 32];
    let dag_run_id = seed_candidate_ready_run_with_accepted_verdict(
        &runtime,
        workspace_id,
        tree_digest,
        diff_digest,
    )?;

    let migration_id = Uuid::from_u128(0xA900);
    let dag_run_fact = AutonomySettlementOutboxFact::DagRunSettled(DagRunSettledFact {
        sequence: 1,
        migration_id,
        destination_id: runtime.destination_id(),
        settlement_id: Uuid::from_u128(0xA901),
        workspace_id,
        activity_id: Some(ActivityId::from_uuid(Uuid::from_u128(0xA902))),
        dag_run_id: DagRunId::from_uuid(dag_run_id),
        settled_file_count: 3,
        settled_tree_digest: tree_digest,
        converged_diff_digest: diff_digest,
        coordinator_agent_id: forge_domain::AgentInstanceId::from_uuid(Uuid::from_u128(0xA903)),
        coordinator_session_id: Some(forge_domain::AgentSessionId::from_uuid(Uuid::from_u128(
            0xA904,
        ))),
        settled_at_ms: 250,
    });
    assert_eq!(dag_run_fact.raw_fact_kind(), DAG_RUN_SETTLED_KIND);

    let dag_fact =
        AutonomySettlementOutboxFact::CoreEffect(EffectFactInput::DagSettled(DagSettledFact {
            sequence: 1,
            migration_id,
            destination_id: runtime.destination_id(),
            settlement_id: Uuid::from_u128(0xA999),
            workspace_id,
            activity_id: ActivityId::from_uuid(Uuid::from_u128(0xA902)),
            goal_id: GoalId::from_uuid(Uuid::from_u128(0xA905)),
            goal_revision: 1,
            dag_revision: 1,
            settled_file_count: 1,
            settled_tree_digest: [0x66; 32],
            coordinator_agent_id: forge_domain::AgentInstanceId::from_uuid(Uuid::from_u128(0xA903)),
            coordinator_session_id: None,
            settled_at_ms: 250,
        }));
    assert_eq!(dag_fact.raw_fact_kind(), DAG_SETTLED_KIND);

    let bridge = runtime.autonomy_outbox_bridge();
    let applied = bridge.apply_outbox_facts(migration_id, &[dag_run_fact])?;
    assert!(!applied.dag_run_settlements[0].replayed);
    assert_eq!(
        applied.dag_run_settlements[0].run.state(),
        DagRunState::Settled
    );
    assert_eq!(bridge.last_dag_run_settled_sequence(migration_id)?, 1);
    assert!(
        bridge
            .apply_outbox_facts(migration_id, &[dag_run_fact])?
            .dag_run_settlements[0]
            .replayed
    );
    Ok(())
}

fn read_member_state_and_watermark(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
) -> TestResult<(DagRunMemberState, u64, Option<Uuid>)> {
    let snap = runtime
        .get_dag_run_snapshot(workspace_id, dag_run_id)?
        .map_err(|e| format!("snapshot: {e}"))?
        .ok_or("missing run snapshot")?;
    let member = snap
        .members()
        .iter()
        .find(|m| m.member_id() == member_id)
        .ok_or("missing member")?;
    Ok((
        member.member_state(),
        member.committed_seen_seq(),
        member.active_snapshot_id(),
    ))
}

#[tokio::test]
async fn dropping_dispatch_member_turn_future_mid_supervision_reconciles_working_state()
-> TestResult {
    let dir = TestRuntimeDir::new("drop-safety")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7007));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0xB100,
            name: "drop-worker",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@drop-worker start work",
        150,
    )?;

    let runner = ScriptedRunner::new();
    let cvar = Arc::new(std::sync::Condvar::new());
    let released = Arc::new(Mutex::new(false));
    runner.push_parked(Arc::clone(&cvar), Arc::clone(&released), 1)?;
    let dispatcher = runtime.dag_run_dispatcher(runner);

    let timed_out = tokio::time::timeout(
        Duration::from_millis(30),
        dispatcher.dispatch_member_turn(sample_dispatch_request(
            workspace_id,
            run.dag_run_id(),
            worker.member_id(),
            200,
        )?),
    )
    .await;
    assert!(
        timed_out.is_err(),
        "caller future must drop mid-supervision"
    );

    let (mid_state, mid_seq, mid_snap) = read_member_state_and_watermark(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
    )?;
    assert_eq!(mid_state, DagRunMemberState::Working);
    assert_eq!(mid_seq, 0);
    assert!(mid_snap.is_some());

    let dup = dispatcher
        .dispatch_member_turn(sample_dispatch_request(
            workspace_id,
            run.dag_run_id(),
            worker.member_id(),
            205,
        )?)
        .await;
    assert!(matches!(
        dup,
        Err(DagRunDispatchError::MemberAlreadyInFlight { .. })
    ));

    *released.lock().map_err(|_| "release lock")? = true;
    cvar.notify_all();
    tokio::time::timeout(Duration::from_secs(3), async {
        while dispatcher.available_total_slots() != DEFAULT_DAG_RUN_SUPERVISION_SLOTS {
            tokio::task::yield_now().await;
        }
    })
    .await?;

    let (final_state, final_seq, final_snap) = read_member_state_and_watermark(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
    )?;
    assert_eq!(final_state, DagRunMemberState::WakeQueued);
    assert_eq!(final_seq, 0);
    assert!(final_snap.is_none());
    Ok(())
}

#[test]
fn working_turn_drop_guard_reconciles_aborted_turn_without_stranding_working_state() -> TestResult {
    let dir = TestRuntimeDir::new("working-guard")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7008));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0xB500,
            name: "guard-worker",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@guard-worker check",
        150,
    )?;
    let dispatcher = runtime.dag_run_dispatcher(ScriptedRunner::new());
    let req = sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 200)?;
    let (_, committed_snapshot) = dispatcher.claim_and_seal_snapshot(&req)?;
    let guard = WorkingTurnDropGuard::arm(
        Arc::clone(&dispatcher.operations),
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
        committed_snapshot.snapshot_id(),
        committed_snapshot.attempt_key(),
        req.dispatched_at_ms,
    );
    drop(guard);

    let (state, seq, active_snap) = read_member_state_and_watermark(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
    )?;
    assert_eq!(state, DagRunMemberState::WakeQueued);
    assert_eq!(seq, 0);
    assert!(active_snap.is_none());
    Ok(())
}

#[test]
fn dispatcher_worker_bearer_file_builder_validates_and_forwards_optional_paths() -> TestResult {
    let dir = TestRuntimeDir::new("bearer-builder")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let scratch = TestNonSsdScratch::new("disp-builder-bearer")?;
    let valid_file = scratch.0.join("valid.bearer");
    std::fs::write(&valid_file, "tok-valid")?;
    let symlink_file = scratch.0.join("link.bearer");
    std::os::unix::fs::symlink(&valid_file, &symlink_file)?;
    let oversized_file = scratch.0.join("oversized.bearer");
    std::fs::write(&oversized_file, vec![b'a'; 4_097])?;
    let ssd_file = PathBuf::from(crate::execution_supervisor::FORBIDDEN_SSD_BUILD_PREFIX)
        .join("dag-run-worker.bearer");

    let none_disp = runtime
        .dag_run_dispatcher(ScriptedRunner::new())
        .with_optional_worker_bearer_file(None)?;
    assert_eq!(none_disp.worker_bearer_file(), None);

    let some_disp = runtime
        .dag_run_dispatcher(ScriptedRunner::new())
        .with_optional_worker_bearer_file(Some(valid_file.clone()))?;
    assert_eq!(some_disp.worker_bearer_file(), Some(valid_file.as_path()));

    for bad_path in [symlink_file, oversized_file, ssd_file] {
        assert!(matches!(
            runtime
                .dag_run_dispatcher(ScriptedRunner::new())
                .with_worker_bearer_file(bad_path.clone()),
            Err(ExecutionSupervisorError::InvalidExecutionContext(_))
        ));
        assert!(matches!(
            runtime
                .dag_run_dispatcher(ScriptedRunner::new())
                .with_optional_worker_bearer_file(Some(bad_path)),
            Err(ExecutionSupervisorError::InvalidExecutionContext(_))
        ));
    }
    Ok(())
}

#[tokio::test]
async fn clean_exit_hook_captures_output_on_zero_exit_skips_nonzero_and_recovers_on_error()
-> TestResult {
    let dir = TestRuntimeDir::new("clean-exit-hook")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7025));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0x7900,
            name: "hook-worker",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@hook-worker build candidate",
        150,
    )?;

    let runner = ScriptedRunner::new();
    runner.push_exit(1)?;
    runner.push_exit(0)?;
    runner.push_exit(0)?;
    let dispatcher = runtime.dag_run_dispatcher(runner);

    let crash_outcome = dispatcher
        .dispatch_member_turn_with_clean_exit_hook(
            sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 200)?,
            |_, _| async { Err(DagRunDispatchError::ForgeBridge("must not run on crash")) },
        )
        .await?;
    assert!(matches!(
        crash_outcome.disposition,
        DagRunTurnDisposition::TransientFailed {
            exit_code: Some(1),
            ..
        }
    ));

    let expected_oid = DagRunCommitOid::new("0123456789abcdef0123456789abcdef01234567")?;
    let captured_oid = expected_oid.clone();
    let clean_outcome = dispatcher
        .dispatch_member_turn_with_clean_exit_hook(
            sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 250)?,
            move |_, _| async move {
                Ok(Some(DagRunTurnOutput {
                    commit_oid: captured_oid,
                    tree_blake3: [0xAB; 32],
                }))
            },
        )
        .await?;
    assert_eq!(
        clean_outcome.disposition.member().last_output_commit_oid(),
        Some(&expected_oid)
    );
    assert_eq!(
        clean_outcome.disposition.member().last_output_tree_blake3(),
        Some([0xAB; 32])
    );

    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@hook-worker second task",
        300,
    )?;
    let hook_err = dispatcher
        .dispatch_member_turn_with_clean_exit_hook(
            sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 350)?,
            |_, _| async { Err(DagRunDispatchError::ForgeBridge("unavailable")) },
        )
        .await;
    assert!(matches!(
        hook_err,
        Err(DagRunDispatchError::ForgeBridge("unavailable"))
    ));
    let snapshot = runtime
        .get_dag_run_snapshot(workspace_id, run.dag_run_id())?
        .map_err(|e| format!("snapshot: {e}"))?
        .ok_or("missing snapshot")?;
    let recovered_member = snapshot
        .members()
        .iter()
        .find(|m| m.member_id() == worker.member_id())
        .ok_or("missing worker")?;
    assert_eq!(recovered_member.member_state(), DagRunMemberState::Stopped);
    assert_eq!(recovered_member.committed_seen_seq(), 1);
    Ok(())
}

async fn wait_for_spawned_pgid(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
) -> TestResult<u32> {
    use forge_domain::{AgentAssignmentId, DagNodeId, DagRevisionNumber};
    use heterarchy_orchestration_operations::{ExecutionAttemptKey, LaunchLedgerState};

    let attempt_key = ExecutionAttemptKey::new(
        workspace_id,
        GoalId::from_uuid(dag_run_id),
        DagRevisionNumber::INITIAL,
        DagNodeId::from_uuid(dag_run_id),
        AgentAssignmentId::from_uuid(member_id),
        1,
    )?;
    let wait_deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let ops_handle = runtime.operations_catalog();
        let maybe_pgid = {
            let guard = ops_handle.catalog.lock().map_err(|_| "ops poisoned")?;
            guard
                .get_assignment_execution_snapshot(attempt_key)?
                .and_then(|(_, ledger)| match ledger.state() {
                    LaunchLedgerState::Spawned { ownership, .. } => Some(ownership.pgid()),
                    _ => None,
                })
        };
        if let Some(pgid) = maybe_pgid {
            return Ok(pgid);
        }
        assert!(
            std::time::Instant::now() < wait_deadline,
            "timed out waiting for Spawned launch ledger"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

fn assert_pgid_terminated(pgid: u32) -> TestResult {
    let ps_out = std::process::Command::new("/bin/ps")
        .args(["-axo", "pid=,pgid=,state="])
        .output()?;
    let survivors: Vec<&str> = std::str::from_utf8(&ps_out.stdout)?
        .lines()
        .filter(|line| {
            line.split_whitespace()
                .nth(1)
                .and_then(|raw| raw.parse::<u32>().ok())
                == Some(pgid)
        })
        .collect();
    assert!(
        survivors.is_empty(),
        "expected process group {pgid} to be fully terminated and reaped, found: {survivors:?}"
    );
    Ok(())
}

#[tokio::test]
async fn abort_cancels_inflight_process_group_reaps_descendants_and_restores_slots() -> TestResult {
    use crate::execution_supervisor::{
        CommandOverride, LocalProcessRunner, LocalProcessRunnerConfig,
    };
    use heterarchy_orchestration_operations::LaunchUnknownReason;

    let dir = TestRuntimeDir::new("abort-cancels-pgid")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x7099));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0x70A0,
            name: "abort-worker",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;

    let runner = LocalProcessRunner::new(
        LocalProcessRunnerConfig::new()
            .with_command_override(CommandOverride::new("/bin/sh", ["-c", "sleep 30 & wait"])),
    );
    let dispatcher = runtime.dag_run_dispatcher(runner);
    let initial_total = dispatcher.available_total_slots();
    let initial_parent = dispatcher.available_parent_spawner_slots();

    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@abort-worker run long job",
        200,
    )?;

    let mut req = sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 250)?;
    req.timeouts = ExecutionTimeouts::new(2_000, 30_000, 500)?;
    let dispatch_handle = {
        let dispatcher_clone = dispatcher.clone();
        tokio::spawn(async move { dispatcher_clone.dispatch_member_turn(req).await })
    };

    let pgid =
        wait_for_spawned_pgid(&runtime, workspace_id, run.dag_run_id(), worker.member_id()).await?;

    let aborted = runtime
        .abort_dag_run(workspace_id, run.dag_run_id(), 300)?
        .map_err(|e| format!("abort_dag_run: {e}"))?;
    assert_eq!(aborted.state(), DagRunState::Aborted);
    let signalled = dispatcher
        .cancel_and_wait_inflight_run(run.dag_run_id(), Duration::from_secs(5))
        .await;
    assert_eq!(signalled, 1);

    let outcome = dispatch_handle.await??;
    assert!(matches!(
        outcome.supervision,
        crate::execution_supervisor::SupervisionOutcome::Unknown {
            reason: LaunchUnknownReason::ForcedTermination,
            ..
        }
    ));
    assert!(matches!(
        outcome.disposition,
        DagRunTurnDisposition::CancelledWhileWorking { .. }
    ));
    assert_eq!(dispatcher.available_total_slots(), initial_total);
    assert_eq!(dispatcher.available_parent_spawner_slots(), initial_parent);
    assert_pgid_terminated(pgid)
}

fn live_pgid_members(pgid: u32) -> TestResult<Vec<u32>> {
    let ps_out = std::process::Command::new("/bin/ps")
        .args(["-axo", "pid=,pgid=,state="])
        .output()?;
    let mut live = Vec::new();
    for line in std::str::from_utf8(&ps_out.stdout)?.lines() {
        let mut parts = line.split_whitespace();
        let (Some(process_id_raw), Some(group_id_raw), Some(state)) =
            (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if group_id_raw.parse::<u32>().ok() == Some(pgid)
            && !state.starts_with('Z')
            && !state.starts_with('z')
            && let Ok(pid) = process_id_raw.parse::<u32>()
        {
            live.push(pid);
        }
    }
    Ok(live)
}

struct StalledPollRunner {
    inner: crate::execution_supervisor::LocalProcessRunner,
    release_gate: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl crate::execution_supervisor::ExecutionRunner for StalledPollRunner {
    fn current_boot_id(&self) -> Result<String, ExecutionSupervisorError> {
        self.inner.current_boot_id()
    }

    fn spawn_prepared(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
    ) -> Result<SpawnedProcessHandle, ExecutionSupervisorError> {
        self.inner.spawn_prepared(snapshot)
    }

    fn spawn_prepared_with_context_and_cancellation(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        context: &crate::execution_supervisor::CliExecutionContext,
        cancellation: &crate::execution_supervisor::ExecutionCancellation,
    ) -> Result<SpawnedProcessHandle, ExecutionSupervisorError> {
        self.inner
            .spawn_prepared_with_context_and_cancellation(snapshot, context, cancellation)
    }

    fn poll_leader_exited(
        &self,
        handle: &mut SpawnedProcessHandle,
    ) -> Result<bool, ExecutionSupervisorError> {
        let (lock, cvar) = &*self.release_gate;
        if let Ok(guard) = lock.lock() {
            let _ = cvar.wait_timeout_while(guard, Duration::from_secs(3), |released| !*released);
        }
        self.inner.poll_leader_exited(handle)
    }

    fn verify_ownership(
        &self,
        ownership: &ProcessOwnershipIdentity,
    ) -> Result<OwnershipVerification, ExecutionSupervisorError> {
        self.inner.verify_ownership(ownership)
    }

    fn terminate_owned_group(
        &self,
        handle: &mut SpawnedProcessHandle,
        grace_period: Duration,
    ) -> Result<TerminationDisposition, ExecutionSupervisorError> {
        self.inner.terminate_owned_group(handle, grace_period)
    }

    fn terminate_verified_group_out_of_band(
        &self,
        ownership: &ProcessOwnershipIdentity,
        grace_period: Duration,
    ) -> Result<TerminationDisposition, ExecutionSupervisorError> {
        self.inner
            .terminate_verified_group_out_of_band(ownership, grace_period)
    }
}

#[tokio::test]
async fn cancel_and_wait_out_of_band_fallback_terminates_verified_group_on_budget_expiry()
-> TestResult {
    use crate::execution_supervisor::{
        CommandOverride, LocalProcessRunner, LocalProcessRunnerConfig,
    };

    let dir = TestRuntimeDir::new("oob-abort-fallback")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x70B0));
    let (run, coordinator) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        &ShareWorkerSeed {
            seed: 0x70B1,
            name: "stalled-worker",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;

    let release_gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let runner = StalledPollRunner {
        inner: LocalProcessRunner::new(
            LocalProcessRunnerConfig::new()
                .with_command_override(CommandOverride::new("/bin/sh", ["-c", "sleep 30 & wait"])),
        ),
        release_gate: Arc::clone(&release_gate),
    };
    let dispatcher = runtime.dag_run_dispatcher(runner);
    let initial_total = dispatcher.available_total_slots();

    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coordinator.member_id(),
        "@stalled-worker run stalled job",
        200,
    )?;

    let mut req = sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 250)?;
    req.timeouts = ExecutionTimeouts::new(2_000, 30_000, 300)?;
    let dispatch_handle = {
        let dispatcher_clone = dispatcher.clone();
        tokio::spawn(async move { dispatcher_clone.dispatch_member_turn(req).await })
    };

    let pgid =
        wait_for_spawned_pgid(&runtime, workspace_id, run.dag_run_id(), worker.member_id()).await?;
    let _ = runtime
        .abort_dag_run(workspace_id, run.dag_run_id(), 300)?
        .map_err(|e| format!("abort_dag_run: {e}"))?;

    let signalled = dispatcher
        .cancel_and_wait_inflight_run(run.dag_run_id(), Duration::from_millis(80))
        .await;
    assert_eq!(signalled, 1);

    let live_after_oob = live_pgid_members(pgid)?;
    assert!(
        live_after_oob.is_empty(),
        "expected out-of-band fallback to kill all live processes in pgid {pgid}, found {live_after_oob:?}"
    );

    if let Ok(mut released) = release_gate.0.lock() {
        *released = true;
        release_gate.1.notify_all();
    }
    let _ = dispatch_handle.await??;
    assert_eq!(dispatcher.available_total_slots(), initial_total);
    assert_pgid_terminated(pgid)
}

#[tokio::test]
async fn verifier_full_access_dispatch_unlocks_unsandboxed_execution_while_snapshot_keeps_write_false()
-> TestResult {
    let dir = TestRuntimeDir::new("verifier-full-access")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let ws = WorkspaceId::from_uuid(Uuid::from_u128(0x70E1));
    let (run, coord) = setup_dag_run_with_coordinator(&runtime, ws)?;
    let runner = ScriptedRunner::new();
    let dispatcher = runtime.dag_run_dispatcher(runner.clone());
    let ver = add_inherit_verifier(&runtime, ws, run.dag_run_id(), 0xD900, "verifier-1", 210)?;

    for (ts, body, perms) in [
        (
            215,
            "@verifier-1 run full verification",
            ExecutionPermissions::new(true, true, true),
        ),
        (
            230,
            "@verifier-1 run approve-for-me verification",
            ExecutionPermissions::new(true, true, false),
        ),
    ] {
        post_run_event(&runtime, ws, run.dag_run_id(), coord.member_id(), body, ts)?;
        let mut req = sample_dispatch_request(ws, run.dag_run_id(), ver.member_id(), ts + 5)?;
        req.permissions = perms;
        let _ = dispatcher.dispatch_member_turn(req).await?;
    }

    let invocations = runner.recorded_invocations()?;
    assert_eq!(invocations.len(), 2);
    let resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");

    let (full_snap, full_ctx) = &invocations[0];
    assert!(!full_snap.permissions().allow_workspace_write());
    assert!(full_snap.permissions().allow_local_shell() && full_snap.permissions().allow_network());
    assert!(full_ctx.unsandboxed_full_access() && full_ctx.allow_ssd_build_dir());
    let full_plan =
        resolver.resolve_with_env_and_context(full_snap, [("PATH", "/usr/bin:/bin")], full_ctx)?;
    assert!(
        full_plan
            .args()
            .iter()
            .any(|a| a == "--dangerously-skip-permissions")
    );
    assert!(
        !full_plan
            .args()
            .iter()
            .any(|a| a == "--sandbox" || a == "auto")
    );

    let (approve_snap, approve_ctx) = &invocations[1];
    assert!(!approve_snap.permissions().allow_workspace_write());
    assert!(
        approve_snap.permissions().allow_local_shell()
            && !approve_snap.permissions().allow_network()
    );
    assert!(!approve_ctx.unsandboxed_full_access() && approve_ctx.allow_ssd_build_dir());
    let approve_plan = resolver.resolve_with_env_and_context(
        approve_snap,
        [("PATH", "/usr/bin:/bin")],
        approve_ctx,
    )?;
    assert!(approve_plan.args().iter().any(|a| a == "--sandbox"));
    assert!(
        !approve_plan
            .args()
            .iter()
            .any(|a| a == "--dangerously-skip-permissions")
    );
    Ok(())
}

#[tokio::test]
async fn read_only_six_roles_forbid_unsandboxed_full_access_and_workspace_write() -> TestResult {
    let dir = TestRuntimeDir::new("six-role-readonly-ctx")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let ws = WorkspaceId::from_uuid(Uuid::from_u128(0x70E9));
    let (run, coord) = setup_dag_run_with_coordinator(&runtime, ws)?;
    let runner = ScriptedRunner::new();
    let dispatcher = runtime.dag_run_dispatcher(runner.clone());

    // First verify Coordinator itself obeys strict read-only permissions & sandbox policy.
    runtime
        .post_dag_run_event(&PostDagRunEventCommand {
            event_id: Uuid::now_v7(),
            workspace_id: ws,
            dag_run_id: run.dag_run_id(),
            author: DagRunEventAuthor::System,
            body: "@coordinator run audited read-only turn".to_owned(),
            created_at_ms: 190,
        })?
        .map_err(|e| format!("post coord wake: {e}"))?;
    let mut coord_req = sample_dispatch_request(ws, run.dag_run_id(), coord.member_id(), 195)?;
    coord_req.permissions = ExecutionPermissions::new(true, true, true);
    coord_req.allow_subagents = true;
    let _ = dispatcher.dispatch_member_turn(coord_req).await?;
    let coord_invocations = runner.recorded_invocations()?;
    let (coord_snap, coord_ctx) = &coord_invocations[0];
    assert!(!coord_snap.permissions().allow_workspace_write());
    assert!(!coord_ctx.unsandboxed_full_access());
    assert!(!coord_ctx.allow_ssd_build_dir());
    assert_eq!(
        coord_ctx.subagent_policy(),
        crate::execution_supervisor::SubagentExecutionPolicy::ReadOnlyResearch
    );

    let cases = [
        (
            0xD910_u128,
            "researcher-1",
            DagRunRoleKind::Researcher,
            crate::execution_supervisor::SubagentExecutionPolicy::ReadOnlyResearch,
        ),
        (
            0xD920_u128,
            "reviewer-1",
            DagRunRoleKind::Reviewer,
            crate::execution_supervisor::SubagentExecutionPolicy::ReadOnlyResearch,
        ),
        (
            0xD930_u128,
            "synthesizer-1",
            DagRunRoleKind::Synthesizer,
            crate::execution_supervisor::SubagentExecutionPolicy::Disabled,
        ),
    ];

    for (idx, (seed, name, role_kind, expected_subagent)) in cases.into_iter().enumerate() {
        let (prof_id, _) =
            create_active_profile(&runtime, seed, name, CliEngine::Agy, "gemini-4-neon")?;
        let member = runtime
            .add_dag_run_member(&AddDagRunMemberCommand {
                member_id: Uuid::from_u128(seed + 1),
                workspace_id: ws,
                dag_run_id: run.dag_run_id(),
                roster_name: name.to_owned(),
                role_kind,
                parent_member_id: Some(coord.member_id()),
                workspace_mode: DagRunWorkspaceMode::Inherit,
                worktree_path: None,
                identity: member_identity(prof_id, seed + 2)?,
                added_at_ms: 200 + i64::try_from(idx)?,
            })?
            .map_err(|e| format!("add {name}: {e}"))?;

        let ts = 220 + i64::try_from(idx)? * 10;
        post_run_event(
            &runtime,
            ws,
            run.dag_run_id(),
            coord.member_id(),
            &format!("@{name} run audited turn"),
            ts,
        )?;
        let mut req = sample_dispatch_request(ws, run.dag_run_id(), member.member_id(), ts + 5)?;
        req.permissions = ExecutionPermissions::new(true, true, true);
        req.allow_subagents = true;
        let _ = dispatcher.dispatch_member_turn(req).await?;

        let invocations = runner.recorded_invocations()?;
        let (snap, ctx) = &invocations[idx + 1];
        assert!(
            !snap.permissions().allow_workspace_write(),
            "{role_kind:?} must never receive workspace write permission"
        );
        assert!(
            !ctx.unsandboxed_full_access(),
            "{role_kind:?} must never unlock unsandboxed full access"
        );
        assert!(
            !ctx.allow_ssd_build_dir(),
            "{role_kind:?} must not unlock SSD build dir"
        );
        assert_eq!(ctx.subagent_policy(), expected_subagent);
    }
    Ok(())
}

#[test]
fn circuit_breaker_enforces_retry_after_transient_window_backoff_and_governance_exclusion()
-> TestResult {
    let catalog = crate::dag_run_autonomous::model_catalog::parse_and_validate_model_catalog(
        crate::dag_run_autonomous::model_catalog::BUNDLED_MODEL_CATALOG_TOML,
    )?;
    let breaker = ProviderCircuitBreakerRegistry::new(CircuitBreakerConfig::from_catalog(&catalog));

    // 1. Single HTTP 429 with explicit Retry-After immediately opens circuit for Retry-After window.
    let rate_limit = breaker.record_failure(&ProviderFailureObservation {
        provider: CliEngine::Codex,
        model_id: "gpt-6-luna".to_owned(),
        kind: ProviderFailureKind::RateLimited,
        retry_after_ms: Some(180_000),
        model_cooldown_seconds: Some(120),
        observed_at_ms: 10_000,
    });
    assert!(rate_limit.tripped);
    assert_eq!(rate_limit.cooldown_until_ms, Some(190_000));
    assert!(breaker.is_benched(CliEngine::Codex, "gpt-6-luna", 100_000));
    assert!(!breaker.is_benched(CliEngine::Codex, "gpt-6-luna", 190_000));
    assert!(matches!(
        breaker.state(CliEngine::Codex, "gpt-6-luna", 190_000),
        CircuitBreakerState::HalfOpen {
            consecutive_trips: 1,
            ..
        }
    ));

    // Clean success from HalfOpen closes the breaker and resets trip escalation.
    breaker.record_success(CliEngine::Codex, "gpt-6-luna");
    assert_eq!(
        breaker.state(CliEngine::Codex, "gpt-6-luna", 190_001),
        CircuitBreakerState::Closed
    );

    // 2. Transient 5xx requires threshold (2) failures inside sliding window before tripping,
    //    and consecutive trips double cooldown up to max_cooldown_ms (900_000 ms).
    let first_503 = breaker.record_failure(&ProviderFailureObservation {
        provider: CliEngine::Claude,
        model_id: "claude-sonnet-5-5".to_owned(),
        kind: ProviderFailureKind::TransientUpstream,
        retry_after_ms: None,
        model_cooldown_seconds: Some(120),
        observed_at_ms: 1_000,
    });
    assert!(!first_503.tripped);
    let second_503 = breaker.record_failure(&ProviderFailureObservation {
        provider: CliEngine::Claude,
        model_id: "claude-sonnet-5-5".to_owned(),
        kind: ProviderFailureKind::TransientUpstream,
        retry_after_ms: None,
        model_cooldown_seconds: Some(120),
        observed_at_ms: 2_000,
    });
    assert!(second_503.tripped);
    assert_eq!(second_503.cooldown_until_ms, Some(122_000));

    let retrip = breaker.record_failure(&ProviderFailureObservation {
        provider: CliEngine::Claude,
        model_id: "claude-sonnet-5-5".to_owned(),
        kind: ProviderFailureKind::QuotaExhausted,
        retry_after_ms: None,
        model_cooldown_seconds: Some(120),
        observed_at_ms: 130_000,
    });
    assert!(retrip.tripped);
    assert_eq!(retrip.cooldown_until_ms, Some(370_000)); // 240s exponential backoff

    // 3. Governance exclusion is strictly enforced alongside circuit benching:
    //    gpt-6-luna fallback chain is ["gpt-6.1-terra", "claude-sonnet-5-5", "gemini-4-carbon"].
    //    Exclude gpt-6.1-terra, bench claude-sonnet-5-5 -> must pick gemini-4-carbon.
    let available =
        std::collections::BTreeSet::from([CliEngine::Codex, CliEngine::Agy, CliEngine::Claude]);
    let excluded = std::collections::BTreeSet::from(["gpt-6.1-terra".to_owned()]);
    let selected = breaker
        .select_fallback_candidate(&FallbackSelectionContext {
            catalog: &catalog,
            current_model_id: "gpt-6-luna",
            role_kind: DagRunRoleKind::Worker,
            task_lane: None,
            excluded_models: &excluded,
            available_providers: &available,
            now_ms: 140_000,
        })
        .ok_or("expected gemini-4-carbon fallback candidate")?;
    assert_eq!(selected.provider, CliEngine::Agy);
    assert_eq!(selected.model_id, "gemini-4-carbon");

    // Retry-After header parsing covers delta-seconds and rejects negative/garbage values.
    assert_eq!(
        parse_retry_after_ms("HTTP 429 Too Many Requests\nRetry-After: 45\n"),
        Some(45_000)
    );
    assert_eq!(parse_retry_after_ms("rate limit exceeded"), None);
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn auto_model_failover_switches_preserving_watermark_skips_excluded_and_caps_flapping_at_three()
-> TestResult {
    let dir = TestRuntimeDir::new("auto-failover-s1")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x70F1));

    // Create run with `gpt-6.1-terra` explicitly excluded by governance policy.
    let run = runtime
        .create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::now_v7(),
            workspace_id,
            title: "S1 auto-model failover test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 6,
            max_spawn_depth: 2,
            max_total_turns: 64,
            required_verifier_quorum: 1,
            excluded_models: std::collections::BTreeSet::from(["gpt-6.1-terra".to_owned()]),
            baseline_commit_oid: DagRunCommitOid::new("0123456789abcdef0123456789abcdef01234567")?,
            baseline_tree_blake3: [0x22; 32],
            created_at_ms: 100,
        })?
        .map_err(|e| format!("create_dag_run: {e}"))?;
    let (coord_prof, _) = create_active_profile(
        &runtime,
        0xF100,
        "coord-s1",
        CliEngine::Codex,
        "gpt-6.2-astra",
    )?;
    let coord = runtime
        .add_dag_run_member(&AddDagRunMemberCommand {
            member_id: Uuid::from_u128(0xF101),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            roster_name: "coordinator".to_owned(),
            role_kind: DagRunRoleKind::Coordinator,
            parent_member_id: None,
            workspace_mode: DagRunWorkspaceMode::Inherit,
            worktree_path: None,
            identity: member_identity(coord_prof, 0xF102)?,
            added_at_ms: 110,
        })?
        .map_err(|e| format!("add coordinator: {e}"))?;

    let (worker_recover, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        &ShareWorkerSeed {
            seed: 0xF200,
            name: "worker-recover",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;
    let (worker_flap, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        &ShareWorkerSeed {
            seed: 0xF300,
            name: "worker-flap",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 121,
        },
    )?;

    let runner = ScriptedRunner::new();
    // worker-recover: 1st attempt hits exit 75 (auto-failover -> claude-sonnet-5-5), 2nd succeeds.
    runner.push_exit(DEFAULT_QUOTA_EXIT_CODE)?;
    runner.push_exit(0)?;
    // worker-flap: 4 consecutive exit 75 failures -> switches 3 times, 4th escalates to SuspendedQuota.
    for _ in 0..4 {
        runner.push_exit(DEFAULT_QUOTA_EXIT_CODE)?;
    }

    let receipts: Arc<Mutex<Vec<ModelAutoFailoverReceipt>>> = Arc::new(Mutex::new(Vec::new()));
    let receipts_hook = Arc::clone(&receipts);
    let dispatcher = runtime
        .dag_run_dispatcher(runner.clone())
        .with_auto_failover(AutoFailoverPolicy {
            available_providers: std::collections::BTreeSet::from([
                CliEngine::Codex,
                CliEngine::Agy,
                CliEngine::Claude,
            ]),
            task_lane: None,
            catalog_override: None,
            max_auto_switches_per_turn: Some(MAX_AUTO_SWITCHES_PER_TURN),
        })
        .with_auto_failover_hook(move |receipt: &ModelAutoFailoverReceipt| {
            if let Ok(mut guard) = receipts_hook.lock() {
                guard.push(receipt.clone());
            }
        });

    // Scenario A: single quota failure auto-fails over skipping excluded `gpt-6.1-terra`,
    // preserves `committed_seen_seq == 0`, and succeeds cleanly on retry with zero lost events.
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        "@worker-recover execute assigned slice",
        200,
    )?;
    let failover_turn = dispatch_turn_at(
        &dispatcher,
        workspace_id,
        run.dag_run_id(),
        worker_recover.member_id(),
        250,
    )
    .await?;
    let DagRunTurnDisposition::AutoFailedOver {
        member: after_switch,
        receipt,
        ..
    } = failover_turn.disposition
    else {
        return Err(format!(
            "expected AutoFailedOver, got {:?}",
            failover_turn.disposition
        )
        .into());
    };
    assert_eq!(after_switch.member_state(), DagRunMemberState::WakeQueued);
    assert_eq!(after_switch.committed_seen_seq(), 0);
    assert_eq!(receipt.from_model_id, "gpt-6-luna");
    assert_eq!(receipt.to_provider, CliEngine::Claude);
    assert_eq!(receipt.to_model_id, "claude-sonnet-5-5");
    assert_eq!(receipt.switch_ordinal_for_turn, 1);
    assert_eq!(receipt.preserved_committed_seen_seq, 0);

    let recovered = dispatch_turn_at(
        &dispatcher,
        workspace_id,
        run.dag_run_id(),
        worker_recover.member_id(),
        300,
    )
    .await?;
    assert!(matches!(
        recovered.disposition,
        DagRunTurnDisposition::Completed { ref member, exit_code: 0 }
            if member.committed_seen_seq() > 0
    ));
    let snaps = runner.recorded_snapshots()?;
    assert_eq!(snaps[1].resolved_model(), "claude-sonnet-5-5");

    // Scenario B: fresh breaker + 4 consecutive quota failures hit anti-flapping cap (3 switches)
    // and cleanly escalate to SuspendedQuota on the 4th failure without thrashing.
    let flap_breaker = Arc::new(ProviderCircuitBreakerRegistry::default());
    let flap_dispatcher = dispatcher.with_circuit_breaker(flap_breaker);
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        "@worker-flap execute flapping stress test",
        400,
    )?;
    for expected_ordinal in 1..=3_u32 {
        let out = dispatch_turn_at(
            &flap_dispatcher,
            workspace_id,
            run.dag_run_id(),
            worker_flap.member_id(),
            450 + i64::from(expected_ordinal) * 10,
        )
        .await?;
        match out.disposition {
            DagRunTurnDisposition::AutoFailedOver {
                member, receipt, ..
            } => {
                assert_eq!(member.member_state(), DagRunMemberState::WakeQueued);
                assert_eq!(member.committed_seen_seq(), 0);
                assert_eq!(receipt.switch_ordinal_for_turn, expected_ordinal);
                assert_ne!(receipt.to_model_id, "gpt-6.1-terra");
            }
            other => {
                return Err(format!(
                    "expected AutoFailedOver on switch #{expected_ordinal}, got {other:?}"
                )
                .into());
            }
        }
    }
    let fourth = dispatch_turn_at(
        &flap_dispatcher,
        workspace_id,
        run.dag_run_id(),
        worker_flap.member_id(),
        520,
    )
    .await?;
    assert!(matches!(
        fourth.disposition,
        DagRunTurnDisposition::SuspendedQuota { ref member, .. }
            if member.member_state() == DagRunMemberState::SuspendedQuota
                && member.committed_seen_seq() == 0
    ));
    assert_eq!(
        receipts.lock().map_err(|_| "receipts lock")?.len(),
        4,
        "1 recovery switch + 3 flapping switches before cap escalation"
    );
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn rate_limit_429_and_transient_503_in_stderr_auto_failover_with_retry_after_and_watermark_preservation()
-> TestResult {
    let dir = TestRuntimeDir::new("auto-failover-429-503")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x70F2));
    let run = runtime
        .create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::now_v7(),
            workspace_id,
            title: "S1 429/503 stderr failover test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 4,
            max_spawn_depth: 2,
            max_total_turns: 32,
            required_verifier_quorum: 1,
            excluded_models: std::collections::BTreeSet::from(["gpt-6.1-terra".to_owned()]),
            baseline_commit_oid: DagRunCommitOid::new("0123456789abcdef0123456789abcdef01234567")?,
            baseline_tree_blake3: [0x24; 32],
            created_at_ms: 100,
        })?
        .map_err(|e| format!("create_dag_run: {e}"))?;
    let (coord_prof, _) = create_active_profile(
        &runtime,
        0xF400,
        "coord-429",
        CliEngine::Codex,
        "gpt-6.2-astra",
    )?;
    let coord = runtime
        .add_dag_run_member(&AddDagRunMemberCommand {
            member_id: Uuid::from_u128(0xF401),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            roster_name: "coordinator".to_owned(),
            role_kind: DagRunRoleKind::Coordinator,
            parent_member_id: None,
            workspace_mode: DagRunWorkspaceMode::Inherit,
            worktree_path: None,
            identity: member_identity(coord_prof, 0xF402)?,
            added_at_ms: 110,
        })?
        .map_err(|e| format!("add coordinator: {e}"))?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        &ShareWorkerSeed {
            seed: 0xF500,
            name: "worker-429",
            engine: CliEngine::Codex,
            model: "gpt-6-luna",
            added_at_ms: 120,
        },
    )?;

    let runner = ScriptedRunner::new();
    // 1. CLI exits with exit code 1 + stderr 429 & Retry-After: 45 -> immediate AutoFailedOver.
    runner.push_exit_with_diagnostics(
        1,
        "",
        "[STDERR] HTTP 429 Too Many Requests\nRetry-After: 45\n",
    )?;
    // 2. Switched model claude-sonnet-5-5 hits 1st 503 -> below threshold (2), stays TransientFailed.
    runner.push_exit_with_diagnostics(1, "", "[STDERR] HTTP 503 Service Unavailable\n")?;
    // 3. 2nd 503 inside sliding window -> trips circuit, suspends & auto-fails over to gemini-4-carbon.
    runner.push_exit_with_diagnostics(1, "", "[STDERR] HTTP 503 Service Unavailable\n")?;
    // 4. Switched gemini-4-carbon exits 0 -> Completed cleanly with zero lost events.
    runner.push_exit(0)?;

    let dispatcher = runtime
        .dag_run_dispatcher(runner)
        .with_auto_failover(AutoFailoverPolicy {
            available_providers: std::collections::BTreeSet::from([
                CliEngine::Codex,
                CliEngine::Agy,
                CliEngine::Claude,
            ]),
            task_lane: None,
            catalog_override: None,
            max_auto_switches_per_turn: Some(MAX_AUTO_SWITCHES_PER_TURN),
        });

    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        "@worker-429 handle rate limits cleanly",
        200,
    )?;

    let attempt1 = dispatch_turn_at(
        &dispatcher,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
        250,
    )
    .await?;
    let DagRunTurnDisposition::AutoFailedOver {
        member: m1,
        receipt: r1,
        ..
    } = attempt1.disposition
    else {
        return Err(format!(
            "expected AutoFailedOver on 429, got {:?}",
            attempt1.disposition
        )
        .into());
    };
    assert_eq!(r1.failure_kind, ProviderFailureKind::RateLimited);
    assert_eq!(r1.from_model_id, "gpt-6-luna");
    assert_eq!(r1.to_model_id, "claude-sonnet-5-5");
    assert_eq!(m1.committed_seen_seq(), 0);
    assert!(dispatcher.circuit_breaker().is_benched(
        CliEngine::Codex,
        "gpt-6-luna",
        r1.cooldown_until_ms - 1,
    ));
    assert!(!dispatcher.circuit_breaker().is_benched(
        CliEngine::Codex,
        "gpt-6-luna",
        r1.cooldown_until_ms,
    ));

    let attempt2 = dispatch_turn_at(
        &dispatcher,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
        300,
    )
    .await?;
    assert!(matches!(
        attempt2.disposition,
        DagRunTurnDisposition::TransientFailed { ref member, exit_code: Some(1), .. }
            if member.member_state() == DagRunMemberState::WakeQueued
                && member.committed_seen_seq() == 0
    ));

    let attempt3 = dispatch_turn_at(
        &dispatcher,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
        350,
    )
    .await?;
    let DagRunTurnDisposition::AutoFailedOver {
        member: m3,
        receipt: r3,
        ..
    } = attempt3.disposition
    else {
        return Err(format!(
            "expected AutoFailedOver on 2nd 503, got {:?}",
            attempt3.disposition
        )
        .into());
    };
    assert_eq!(r3.failure_kind, ProviderFailureKind::TransientUpstream);
    assert_eq!(r3.from_model_id, "claude-sonnet-5-5");
    assert_eq!(r3.to_provider, CliEngine::Agy);
    assert_eq!(r3.to_model_id, "agy/claude-sonnet-5-5");
    assert_eq!(m3.committed_seen_seq(), 0);

    let attempt4 = dispatch_turn_at(
        &dispatcher,
        workspace_id,
        run.dag_run_id(),
        worker.member_id(),
        400,
    )
    .await?;
    assert!(matches!(
        attempt4.disposition,
        DagRunTurnDisposition::Completed { ref member, exit_code: 0 }
            if member.committed_seen_seq() > 0
    ));
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn consecutive_timeouts_auto_fail_over_preserving_watermark_and_recording_model_cooldown()
-> TestResult {
    let dir = TestRuntimeDir::new("s1-timeout-failover")?;
    let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?;
    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0x70EC));
    let (run, coord) = setup_dag_run_with_coordinator(&runtime, workspace_id)?;
    let (worker, _, _) = add_share_worker(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        &ShareWorkerSeed {
            seed: 0xF600,
            name: "worker-timeout",
            engine: CliEngine::Codex,
            model: "gpt-6.1-terra",
            added_at_ms: 120,
        },
    )?;

    let runner = ScriptedRunner::new();
    runner.push_timeout()?;
    runner.push_timeout()?;
    runner.push_exit(0)?;

    let dispatcher = runtime.dag_run_dispatcher(runner);
    post_run_event(
        &runtime,
        workspace_id,
        run.dag_run_id(),
        coord.member_id(),
        "@worker-timeout survive consecutive timeouts",
        200,
    )?;

    let failover_policy = AutoFailoverPolicy {
        available_providers: std::collections::BTreeSet::from([
            CliEngine::Codex,
            CliEngine::Agy,
            CliEngine::Claude,
        ]),
        task_lane: None,
        catalog_override: None,
        max_auto_switches_per_turn: Some(MAX_AUTO_SWITCHES_PER_TURN),
    };

    // Attempt 1: 1st timeout stays TransientFailed (under threshold 2), records ConsecutiveTimeout.
    let mut req1 =
        sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 250)?;
    req1.timeouts = ExecutionTimeouts::new(2_000, 100, 100)?;
    let t1 = dispatcher
        .dispatch_member_turn_with_clean_exit_hook_and_failover(
            req1,
            |_, _| async { Ok(None) },
            Some(failover_policy.clone()),
        )
        .await?;
    assert!(matches!(
        t1.disposition,
        DagRunTurnDisposition::TransientFailed { ref member, exit_code: None, timed_out: true }
            if member.member_state() == DagRunMemberState::WakeQueued
                && member.committed_seen_seq() == 0
    ));

    // Attempt 2: 2nd timeout in 300s window trips ConsecutiveTimeout -> AutoFailedOver preserving seq=0
    // and honoring gpt-6.1-terra's models.toml min_switch_cooldown_seconds=120.
    let mut req2 =
        sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 350)?;
    req2.timeouts = ExecutionTimeouts::new(2_000, 100, 100)?;
    let t2 = dispatcher
        .dispatch_member_turn_with_clean_exit_hook_and_failover(
            req2,
            |_, _| async { Ok(None) },
            Some(failover_policy.clone()),
        )
        .await?;
    let DagRunTurnDisposition::AutoFailedOver {
        member: m2,
        receipt: r2,
        ..
    } = t2.disposition
    else {
        return Err(format!(
            "expected AutoFailedOver on 2nd timeout, got {:?}",
            t2.disposition
        )
        .into());
    };
    assert_eq!(r2.failure_kind, ProviderFailureKind::ConsecutiveTimeout);
    assert_eq!(r2.from_model_id, "gpt-6.1-terra");
    assert_ne!(r2.to_model_id, "gpt-6.1-terra");
    assert_eq!(m2.committed_seen_seq(), 0);
    // gpt-6.1-terra configures min_switch_cooldown_seconds=120 in models.toml (120_000ms).
    let expected_cooldown_until = r2.switched_at_ms + 120_000;
    assert_eq!(r2.cooldown_until_ms, expected_cooldown_until);
    assert!(dispatcher.circuit_breaker().is_benched(
        CliEngine::Codex,
        "gpt-6.1-terra",
        expected_cooldown_until - 1,
    ));

    // Attempt 3 on switched model succeeds cleanly and advances committed_seen_seq.
    let req3 = sample_dispatch_request(workspace_id, run.dag_run_id(), worker.member_id(), 500)?;
    let t3 = dispatcher
        .dispatch_member_turn_with_clean_exit_hook_and_failover(
            req3,
            |_, _| async { Ok(None) },
            Some(failover_policy),
        )
        .await?;
    assert!(matches!(
        t3.disposition,
        DagRunTurnDisposition::Completed { ref member, exit_code: 0 }
            if member.committed_seen_seq() > 0
    ));
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn g3_context_pack_enforces_byte_caps_round2_dedup_and_fail_open_timeout() -> TestResult {
    use super::context_pack::{
        AlexandriaBriefEntry, AlexandriaBriefSlice, AlexandriaDeliveryStatus, CodeGraphSlice,
        ContextPackDegradedSource, ContextPackError, MAX_ALEXANDRIA_BRIEF_BYTES,
        MAX_CODEGRAPH_SLICE_BYTES, MemberContextDeliveryLedger, TurnContextPack,
        TurnContextPackStatus, assemble_local_turn_context_pack_bounded,
    };

    // 1. Validation fails closed when CodeGraph > 12KB or Alexandria > 16KB / > 8 entries.
    let oversized_cg = TurnContextPack {
        pack_id: "pack-bad-cg".to_owned(),
        status: TurnContextPackStatus::Complete,
        code_graph_slice: CodeGraphSlice {
            rendered_markdown: "x".repeat(MAX_CODEGRAPH_SLICE_BYTES + 1),
            ..CodeGraphSlice::default()
        },
        alexandria_brief_slice: AlexandriaBriefSlice::default(),
        delivered_context_hashes: Vec::new(),
        degraded_reasons: Vec::new(),
        rendered_prompt_section: String::new(),
        total_bytes: 0,
        assembled_at_ms: 100,
    };
    assert_eq!(
        oversized_cg.validate(),
        Err(ContextPackError::CodeGraphBudgetExceeded)
    );

    let oversized_alex = TurnContextPack {
        pack_id: "pack-bad-alex".to_owned(),
        status: TurnContextPackStatus::Complete,
        code_graph_slice: CodeGraphSlice::default(),
        alexandria_brief_slice: AlexandriaBriefSlice {
            context_brief_markdown: "a".repeat(MAX_ALEXANDRIA_BRIEF_BYTES + 1),
            ..AlexandriaBriefSlice::default()
        },
        delivered_context_hashes: Vec::new(),
        degraded_reasons: Vec::new(),
        rendered_prompt_section: String::new(),
        total_bytes: 0,
        assembled_at_ms: 100,
    };
    assert_eq!(
        oversized_alex.validate(),
        Err(ContextPackError::AlexandriaBudgetExceeded)
    );

    // 2. Round 1 delivers full Alexandria entries; Round 2 deduplicates unchanged
    //    (context_id, content_hash) into compact `[already delivered in prior round]` citations
    //    while re-delivering an entry whose content_hash changed.
    let run_id = Uuid::now_v7();
    let member_id = Uuid::now_v7();
    let mut ledger = MemberContextDeliveryLedger::new();
    let pack_r1 = TurnContextPack {
        pack_id: "pack-r1".to_owned(),
        status: TurnContextPackStatus::Complete,
        code_graph_slice: CodeGraphSlice {
            rendered_markdown: "fn solve_graph() -> Result<()>".to_owned(),
            total_bytes: 30,
            ..CodeGraphSlice::default()
        },
        alexandria_brief_slice: AlexandriaBriefSlice {
            entries: vec![
                AlexandriaBriefEntry {
                    context_id: "adr-001".to_owned(),
                    title: "DAG Convergence Rules".to_owned(),
                    score: 0.95,
                    content_hash: "hash_v1_aaa".to_owned(),
                    delivery_status: AlexandriaDeliveryStatus::New,
                    summary_markdown: "FULL_ADR_001_PROSE_BODY".to_owned(),
                    delivered_bytes: 23,
                },
                AlexandriaBriefEntry {
                    context_id: "adr-002".to_owned(),
                    title: "Worktree Isolation".to_owned(),
                    score: 0.88,
                    content_hash: "hash_v1_bbb".to_owned(),
                    delivery_status: AlexandriaDeliveryStatus::New,
                    summary_markdown: "FULL_ADR_002_PROSE_BODY".to_owned(),
                    delivered_bytes: 23,
                },
            ],
            ..AlexandriaBriefSlice::default()
        },
        delivered_context_hashes: Vec::new(),
        degraded_reasons: Vec::new(),
        rendered_prompt_section: String::new(),
        total_bytes: 0,
        assembled_at_ms: 200,
    };
    let r1 = ledger.render_for_member(run_id, member_id, &pack_r1, 32_000);
    assert_eq!(r1.newly_delivered_count, 2);
    assert_eq!(r1.suppressed_already_delivered_count, 0);
    assert!(r1.rendered_markdown.contains("FULL_ADR_001_PROSE_BODY"));
    assert!(r1.rendered_markdown.contains("FULL_ADR_002_PROSE_BODY"));

    // Round 2: adr-001 unchanged -> suppressed; adr-002 changed hash -> re-delivered.
    let mut pack_r2 = pack_r1.clone();
    pack_r2.pack_id = "pack-r2".to_owned();
    pack_r2.alexandria_brief_slice.entries[1].content_hash = "hash_v2_ccc".to_owned();
    pack_r2.alexandria_brief_slice.entries[1].summary_markdown =
        "UPDATED_ADR_002_PROSE_BODY".to_owned();
    let r2 = ledger.render_for_member(run_id, member_id, &pack_r2, 32_000);
    assert_eq!(r2.suppressed_already_delivered_count, 1);
    assert_eq!(r2.newly_delivered_count, 1);
    assert!(!r2.rendered_markdown.contains("FULL_ADR_001_PROSE_BODY"));
    assert!(
        r2.rendered_markdown
            .contains("[already delivered in prior round] DAG Convergence Rules")
    );
    assert!(r2.rendered_markdown.contains("UPDATED_ADR_002_PROSE_BODY"));

    // 3. Fail-open <=1.5s bounded assembly isolates slow/failing channels cleanly.
    let started = std::time::Instant::now();
    let degraded = assemble_local_turn_context_pack_bounded(
        "pack-timeout".to_owned(),
        Duration::from_millis(60),
        300,
        async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(CodeGraphSlice::default())
        },
        async { Err("alexandria offline".to_owned()) },
    )
    .await;
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(degraded.status, TurnContextPackStatus::DegradedEmpty);
    assert_eq!(degraded.degraded_reasons.len(), 2);
    assert!(
        degraded
            .degraded_reasons
            .iter()
            .any(|r| r.source == ContextPackDegradedSource::Codegraph
                && r.reason_code == "CODEGRAPH_TIMEOUT")
    );
    assert!(
        degraded
            .degraded_reasons
            .iter()
            .any(|r| r.source == ContextPackDegradedSource::Alexandria
                && r.reason_code == "ALEXANDRIA_UNAVAILABLE")
    );
    Ok(())
}

#[test]
fn g3_context_pack_multibyte_utf8_content_hash_dedup_never_panics() {
    use super::context_pack::{
        AlexandriaBriefEntry, AlexandriaBriefSlice, AlexandriaDeliveryStatus, CodeGraphSlice,
        DeliveredContextHash, MemberContextDeliveryLedger, TurnContextPack, TurnContextPackStatus,
    };

    // Byte offset 12 falls strictly inside a 3-byte Hangul scalar in `"sha256:한글해시값-v1"`.
    let multibyte_hash = "sha256:한글해시값-v1".to_owned();
    assert!(!multibyte_hash.is_char_boundary(12));

    let run_id = Uuid::from_u128(0x99A0_0001);
    let member_id = Uuid::from_u128(0x99A0_0002);
    let mut ledger = MemberContextDeliveryLedger::new();

    // Path 1 (`entries` Round-2 dedup) + Path 2 (`suppressed_already_delivered`).
    let pack = TurnContextPack {
        pack_id: "pack-utf8-1".to_owned(),
        status: TurnContextPackStatus::Complete,
        code_graph_slice: CodeGraphSlice::default(),
        alexandria_brief_slice: AlexandriaBriefSlice {
            entries: vec![AlexandriaBriefEntry {
                context_id: "adr-utf8-1".to_owned(),
                title: "UTF-8 Hash Entry".to_owned(),
                score: 0.9,
                content_hash: multibyte_hash.clone(),
                delivery_status: AlexandriaDeliveryStatus::New,
                summary_markdown: "UTF8_BODY".to_owned(),
                delivered_bytes: 9,
            }],
            suppressed_already_delivered: vec![DeliveredContextHash {
                context_id: "adr-utf8-suppressed".to_owned(),
                content_hash: multibyte_hash.clone(),
            }],
            ..AlexandriaBriefSlice::default()
        },
        delivered_context_hashes: Vec::new(),
        degraded_reasons: Vec::new(),
        rendered_prompt_section: String::new(),
        total_bytes: 0,
        assembled_at_ms: 100,
    };
    let r1 = ledger.render_for_member(run_id, member_id, &pack, 32_000);
    assert_eq!(r1.suppressed_already_delivered_count, 1);
    let r2 = ledger.render_for_member(run_id, member_id, &pack, 32_000);
    assert_eq!(r2.suppressed_already_delivered_count, 2);
    assert!(
        r2.rendered_markdown
            .contains("[already delivered in prior round] UTF-8 Hash Entry")
    );

    // Path 3 (`delivered_context_hashes` fallback markdown dedup).
    let fallback_run = Uuid::from_u128(0x99A0_0003);
    let fallback_pack = TurnContextPack {
        pack_id: "pack-utf8-2".to_owned(),
        status: TurnContextPackStatus::Complete,
        code_graph_slice: CodeGraphSlice::default(),
        alexandria_brief_slice: AlexandriaBriefSlice {
            context_brief_markdown: "FALLBACK_UTF8_BRIEF".to_owned(),
            ..AlexandriaBriefSlice::default()
        },
        delivered_context_hashes: vec![DeliveredContextHash {
            context_id: "adr-utf8-fallback".to_owned(),
            content_hash: multibyte_hash,
        }],
        degraded_reasons: Vec::new(),
        rendered_prompt_section: String::new(),
        total_bytes: 0,
        assembled_at_ms: 200,
    };
    let fb1 = ledger.render_for_member(fallback_run, member_id, &fallback_pack, 32_000);
    assert!(fb1.rendered_markdown.contains("FALLBACK_UTF8_BRIEF"));
    let fb2 = ledger.render_for_member(fallback_run, member_id, &fallback_pack, 32_000);
    assert_eq!(fb2.suppressed_already_delivered_count, 1);
    assert!(
        fb2.rendered_markdown
            .contains("[already delivered in prior round] (contextId=adr-utf8-fallback")
    );
}
