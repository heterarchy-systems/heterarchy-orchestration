//! `Builder + Dictionary` test suite for [`super::ExecutionSupervisor`],
//! [`super::LocalProcessRunner`], and [`super::CliExecutableResolver`].

use std::error::Error;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use forge_domain::{
    ActivityId, AgentAssignmentId, DagNodeId, DagRevisionNumber, DirectTokenId, GoalId, WorkspaceId,
};
use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
    ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LaunchLedgerRecord,
    LaunchLedgerState, LaunchUnknownReason, LeaseRef, McpGrant, OperationsCatalog,
    ProcessOwnershipIdentity,
};
use heterarchy_orchestration_sessions::{
    AgentProfileId, AgentProfileRevision, CliEngine, ExecutionPreference, RolePromptDigest,
};
use uuid::Uuid;

use super::invocation::{is_forbidden_ssd_path, validate_worktree_dir_with_forbidden};
use super::local_runner::{
    IMMEDIATE_EXIT_START_TIME, UnconfirmedSpawnGuard, attach_isolated_claude_mcp_config,
    inspect_process_group, prepare_isolated_agy_gemini_dir,
};
use super::{
    BootRecoveryCleanup, CliExecutableResolver, CliExecutionContext, CommandOverride,
    ExecutionCancellation, ExecutionRunner, ExecutionSupervisor, ExecutionSupervisorError,
    FORBIDDEN_SSD_BUILD_PREFIX, LocalProcessRunner, LocalProcessRunnerConfig, MAX_CLI_PROMPT_BYTES,
    OwnershipVerification, SpawnedProcessHandle, SupervisionOutcome, TerminationDisposition,
    current_system_boot_id, validate_worktree_dir, wall_clock_ms,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// Canonical domain fixture dictionary shared across supervisor test scenarios.
mod dict {
    use uuid::Uuid;

    pub const DESTINATION_ID: Uuid = Uuid::from_u128(0x5105_0001);
    pub const WORKSPACE_UUID: Uuid = Uuid::from_u128(0x5105_0002);
    pub const ACTIVITY_UUID: Uuid = Uuid::from_u128(0x5105_0003);
    pub const GOAL_UUID: Uuid = Uuid::from_u128(0x5105_0004);
    pub const NODE_UUID: Uuid = Uuid::from_u128(0x5105_0005);
    pub const ASSIGNMENT_UUID: Uuid = Uuid::from_u128(0x5105_0006);
    pub const PROFILE_UUID: Uuid = Uuid::from_u128(0x5105_0007);
    pub const LEASE_UUID: Uuid = Uuid::from_u128(0x5105_0008);
    pub const MCP_TOKEN_UUID: Uuid = Uuid::from_u128(0x5105_0009);

    pub const DAG_REVISION: i64 = 1;
    pub const PROFILE_REVISION: i64 = 1;
    pub const LEASE_REVISION: u64 = 1;

    pub const COMMITTED_AT_MS: i64 = 1_700_000_000_000;
    pub const MCP_ISSUED_AT_MS: i64 = COMMITTED_AT_MS - 1_000;
    pub const LEASE_EXPIRES_AT_MS: i64 = COMMITTED_AT_MS + 60_000;
    pub const MCP_EXPIRES_AT_MS: i64 = COMMITTED_AT_MS + 60_000;

    pub const DEFAULT_STARTUP_TIMEOUT_MS: u64 = 1_000;
    pub const DEFAULT_EXECUTION_TIMEOUT_MS: u64 = 5_000;
    pub const DEFAULT_TERMINATION_GRACE_MS: u64 = 300;
    pub const FAST_EXECUTION_TIMEOUT_MS: u64 = 150;

    pub const MODEL_CODEX: &str = "gpt-6-luna";
    pub const MODEL_AGY: &str = "claude-sonnet-5-5-medium";
    pub const REASONING_HIGH: &str = "high";
    pub const SHELL_BIN: &str = "/bin/sh";
    pub const PRIOR_OS_BOOT_ID: &str = "boot-epoch-prior-os-instance";
    pub const FORBIDDEN_WORKTREE_SUBPATH: &str = "/Volumes/256.SSD/RustBuild/forbidden-worktree";
}

/// RAII temporary `OperationsCatalog` directory rooted under `std::env::temp_dir()`
/// (which resolves onto `/Volumes/256.SSD/RustBuild/tmp` under `.codex/rust-ssd`).
struct TestCatalogHarness {
    root: PathBuf,
    catalog: Arc<Mutex<OperationsCatalog>>,
}

impl TestCatalogHarness {
    fn open() -> TestResult<Self> {
        let root = std::env::temp_dir().join(format!("exec-supervisor-{}", Uuid::now_v7()));
        fs::create_dir_all(&root)?;
        let db_path = root.join("agent-operations.sqlite3");
        let catalog = OperationsCatalog::open(&db_path, dict::DESTINATION_ID)?;
        Ok(Self {
            root,
            catalog: Arc::new(Mutex::new(catalog)),
        })
    }

    fn supervisor(&self, config: LocalProcessRunnerConfig) -> ExecutionSupervisor {
        ExecutionSupervisor::new(Arc::clone(&self.catalog), LocalProcessRunner::new(config))
    }

    fn read_attempt(
        &self,
        attempt_key: ExecutionAttemptKey,
    ) -> TestResult<(AssignmentExecutionSnapshot, LaunchLedgerRecord)> {
        let guard = self
            .catalog
            .lock()
            .map_err(|_| "operations catalog poisoned")?;
        guard
            .get_assignment_execution_snapshot(attempt_key)?
            .ok_or_else(|| "expected committed snapshot in catalog".into())
    }
}

impl Drop for TestCatalogHarness {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Fluent builder constructing validated [`AssignmentExecutionSnapshot`] fixtures.
struct SnapshotFixtureBuilder {
    snapshot_id: Uuid,
    request_id: Uuid,
    attempt: u32,
    engine: CliEngine,
    model_override: Option<String>,
    reasoning: Option<String>,
    allow_workspace_write: bool,
    allow_local_shell: bool,
    allow_network: bool,
    startup_timeout_ms: u64,
    execution_timeout_ms: u64,
    termination_grace_ms: u64,
    worktree_path: PathBuf,
}

impl SnapshotFixtureBuilder {
    fn new(attempt: u32) -> Self {
        Self {
            snapshot_id: Uuid::now_v7(),
            request_id: Uuid::now_v7(),
            attempt,
            engine: CliEngine::Codex,
            model_override: None,
            reasoning: Some(dict::REASONING_HIGH.to_owned()),
            allow_workspace_write: true,
            allow_local_shell: true,
            allow_network: false,
            startup_timeout_ms: dict::DEFAULT_STARTUP_TIMEOUT_MS,
            execution_timeout_ms: dict::DEFAULT_EXECUTION_TIMEOUT_MS,
            termination_grace_ms: dict::DEFAULT_TERMINATION_GRACE_MS,
            worktree_path: std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
                .map_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")), PathBuf::from),
        }
    }

    fn engine(mut self, engine: CliEngine) -> Self {
        self.engine = engine;
        self
    }

    fn model_override(mut self, model: impl Into<String>) -> Self {
        self.model_override = Some(model.into());
        self
    }

    fn reasoning(mut self, reasoning: Option<&str>) -> Self {
        self.reasoning = reasoning.map(str::to_owned);
        self
    }

    fn allow_workspace_write(mut self, allow: bool) -> Self {
        self.allow_workspace_write = allow;
        self
    }

    fn permissions(mut self, write: bool, local_shell: bool, network: bool) -> Self {
        self.allow_workspace_write = write;
        self.allow_local_shell = local_shell;
        self.allow_network = network;
        self
    }

    fn timeouts(mut self, startup_ms: u64, execution_ms: u64, grace_ms: u64) -> Self {
        self.startup_timeout_ms = startup_ms;
        self.execution_timeout_ms = execution_ms;
        self.termination_grace_ms = grace_ms;
        self
    }

    fn worktree_path(mut self, worktree_path: PathBuf) -> Self {
        self.worktree_path = worktree_path;
        self
    }

    fn build(&self) -> TestResult<AssignmentExecutionSnapshot> {
        let attempt_key = ExecutionAttemptKey::new(
            WorkspaceId::from_uuid(dict::WORKSPACE_UUID),
            GoalId::from_uuid(dict::GOAL_UUID),
            DagRevisionNumber::new(dict::DAG_REVISION)?,
            DagNodeId::from_uuid(dict::NODE_UUID),
            AgentAssignmentId::from_uuid(dict::ASSIGNMENT_UUID),
            self.attempt,
        )?;
        let profile_revision = AgentProfileRevision::new(dict::PROFILE_REVISION)?;
        let digest = RolePromptDigest::new([0xAB; 32])?;
        let model = self.model_override.as_deref().unwrap_or(match self.engine {
            CliEngine::Codex => dict::MODEL_CODEX,
            CliEngine::Agy => dict::MODEL_AGY,
            CliEngine::Claude => "claude-sonnet-5-5",
        });
        let preference = ExecutionPreference::new(
            self.engine,
            model.to_owned(),
            self.reasoning.clone(),
            vec!["rust".to_owned()],
            Some(digest),
        )?;
        let parts = AssignmentExecutionSnapshotParts {
            snapshot_id: self.snapshot_id,
            attempt_key,
            activity_id: ActivityId::from_uuid(dict::ACTIVITY_UUID),
            profile_id: AgentProfileId::from_uuid(dict::PROFILE_UUID)?,
            profile_revision,
            resolved_engine: self.engine,
            resolved_model: model.to_owned(),
            resolved_reasoning: self.reasoning.clone(),
            role_prompt_digest: Some(digest),
            worktree: ForgeWorktreeRef::new(self.worktree_path.clone())?,
            lease: LeaseRef::new(
                dict::LEASE_UUID,
                dict::LEASE_REVISION,
                dict::LEASE_EXPIRES_AT_MS,
            )?,
            mcp_grant: Some(McpGrant::new(
                DirectTokenId::from_uuid(dict::MCP_TOKEN_UUID),
                dict::MCP_ISSUED_AT_MS,
                dict::MCP_EXPIRES_AT_MS,
            )?),
            permissions: ExecutionPermissions::new(
                self.allow_workspace_write,
                self.allow_local_shell,
                self.allow_network,
            ),
            timeouts: ExecutionTimeouts::new(
                self.startup_timeout_ms,
                self.execution_timeout_ms,
                self.termination_grace_ms,
            )?,
            committed_at_ms: dict::COMMITTED_AT_MS,
        };
        Ok(AssignmentExecutionSnapshot::resolve_from_profile(
            parts,
            Some(&preference),
            profile_revision,
        )?)
    }

    fn commit(
        &self,
        harness: &TestCatalogHarness,
    ) -> TestResult<(AssignmentExecutionSnapshot, LaunchLedgerRecord)> {
        let snapshot = self.build()?;
        let mut catalog = harness
            .catalog
            .lock()
            .map_err(|_| "operations catalog poisoned")?;
        Ok(catalog.commit_assignment_execution_snapshot(self.request_id, &snapshot)?)
    }
}

fn shell_override(script: &str) -> LocalProcessRunnerConfig {
    LocalProcessRunnerConfig::new()
        .with_command_override(CommandOverride::new(dict::SHELL_BIN, ["-c", script]))
}

fn wait_for_group_member_count(pgid: u32, min_members: usize, timeout: Duration) -> TestResult {
    let deadline = Instant::now() + timeout;
    loop {
        let group = inspect_process_group(pgid)?;
        if group.live_pids.len() >= min_members {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for pgid {pgid} to reach {min_members} live members; saw {:?}",
                group.live_pids
            )
            .into());
        }
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn direct_runner_proves_parent_and_background_child_share_pgid_and_both_reap() -> TestResult {
    let snapshot = SnapshotFixtureBuilder::new(1).build()?;
    let runner = LocalProcessRunner::new(shell_override("sleep 30 & wait"));

    let mut handle = runner.spawn_prepared(&snapshot)?;
    assert!(handle.has_pinned_child());
    let ownership = handle.ownership().clone();
    assert_eq!(ownership.pid(), ownership.pgid());
    assert_eq!(
        runner.verify_ownership(&ownership)?,
        OwnershipVerification::OwnedAlive
    );

    wait_for_group_member_count(ownership.pgid(), 2, Duration::from_secs(2))?;

    let disposition = runner.terminate_owned_group(
        &mut handle,
        Duration::from_millis(dict::DEFAULT_TERMINATION_GRACE_MS),
    )?;
    assert!(matches!(
        disposition,
        TerminationDisposition::TerminatedAfterTerm | TerminationDisposition::TerminatedAfterKill
    ));
    assert!(handle.has_pinned_child());
    let _ = handle.reap()?;
    assert!(!handle.has_pinned_child());

    let after = inspect_process_group(ownership.pgid())?;
    assert!(after.live_pids.is_empty());
    assert!(after.zombie_pids.is_empty());
    Ok(())
}

#[test]
fn timeout_reaps_entire_process_group_and_transitions_ledger_to_unknown_timed_out() -> TestResult {
    let harness = TestCatalogHarness::open()?;
    let (snapshot, prepared_ledger) = SnapshotFixtureBuilder::new(1)
        .timeouts(
            dict::DEFAULT_STARTUP_TIMEOUT_MS,
            dict::FAST_EXECUTION_TIMEOUT_MS,
            dict::DEFAULT_TERMINATION_GRACE_MS,
        )
        .commit(&harness)?;
    assert_eq!(prepared_ledger.state(), &LaunchLedgerState::Prepared);

    let supervisor = harness.supervisor(shell_override("sleep 30 & wait"));
    let attempt_key = snapshot.attempt_key();
    let outcome = supervisor.supervise_attempt_blocking(attempt_key)?;

    let SupervisionOutcome::TimedOut {
        ledger,
        termination,
    } = outcome
    else {
        return Err("expected TimedOut supervision outcome".into());
    };
    assert!(matches!(
        termination,
        TerminationDisposition::TerminatedAfterTerm | TerminationDisposition::TerminatedAfterKill
    ));

    let LaunchLedgerState::Unknown {
        ownership: Some(ownership),
        reason,
        ..
    } = ledger.state()
    else {
        return Err("expected LaunchLedgerState::Unknown with recorded ownership".into());
    };
    assert_eq!(*reason, LaunchUnknownReason::ExecutionTimedOut);

    let (_, persisted) = harness.read_attempt(attempt_key)?;
    assert_eq!(persisted, ledger);

    let group_after = inspect_process_group(ownership.pgid())?;
    assert!(group_after.live_pids.is_empty());
    assert!(group_after.zombie_pids.is_empty());
    Ok(())
}

#[test]
fn unbounded_execution_timeout_disables_wall_clock_deadline_and_completes() -> TestResult {
    use heterarchy_orchestration_operations::assignment_execution_snapshot::UNBOUNDED_EXECUTION_TIMEOUT_MS;

    let harness = TestCatalogHarness::open()?;
    let (snapshot, _prepared_ledger) = SnapshotFixtureBuilder::new(1)
        .timeouts(
            dict::DEFAULT_STARTUP_TIMEOUT_MS,
            UNBOUNDED_EXECUTION_TIMEOUT_MS,
            dict::DEFAULT_TERMINATION_GRACE_MS,
        )
        .commit(&harness)?;
    assert!(snapshot.timeouts().is_execution_unbounded());

    let supervisor = harness.supervisor(shell_override("sleep 0.05; exit 0"));
    let outcome = supervisor.supervise_attempt_blocking(snapshot.attempt_key())?;
    assert!(matches!(
        outcome,
        SupervisionOutcome::Exited { exit_code: 0, .. }
    ));
    Ok(())
}

#[test]
fn normal_exit_captures_exit_code_and_rejects_same_attempt_rerun() -> TestResult {
    let harness = TestCatalogHarness::open()?;
    let (snapshot, prepared_ledger) = SnapshotFixtureBuilder::new(1).commit(&harness)?;
    let attempt_key = snapshot.attempt_key();

    let supervisor = harness.supervisor(shell_override("exit 42"));
    let outcome = supervisor.supervise_attempt_blocking(attempt_key)?;

    let SupervisionOutcome::Exited { ledger, exit_code } = outcome else {
        return Err("expected Exited supervision outcome".into());
    };
    assert_eq!(exit_code, 42);
    assert!(ledger.revision() > prepared_ledger.revision());
    assert!(matches!(
        ledger.state(),
        LaunchLedgerState::Exited { exit_code: 42, .. }
    ));

    let rerun_err = supervisor
        .supervise_attempt_blocking(attempt_key)
        .err()
        .ok_or("expected re-running exited attempt to be rejected")?;
    assert!(matches!(
        rerun_err,
        ExecutionSupervisorError::AttemptNotPrepared(_)
    ));

    let (_, persisted_after_rerun) = harness.read_attempt(attempt_key)?;
    assert_eq!(persisted_after_rerun.revision(), ledger.revision());
    Ok(())
}

#[test]
fn boot_recovery_reconciles_prepared_and_spawned_without_signaling_unpinned_orphan() -> TestResult {
    let harness = TestCatalogHarness::open()?;
    let (snapshot_prepared, _) = SnapshotFixtureBuilder::new(1).commit(&harness)?;
    let (snapshot_spawned, ledger_spawned_prep) =
        SnapshotFixtureBuilder::new(2).commit(&harness)?;

    let runner = LocalProcessRunner::new(shell_override("sleep 30 & wait"));
    let mut orphan_handle = runner.spawn_prepared(&snapshot_spawned)?;
    let ownership = orphan_handle.ownership().clone();
    wait_for_group_member_count(ownership.pgid(), 2, Duration::from_secs(2))?;

    let spawned_at_ms = wall_clock_ms()?.max(dict::COMMITTED_AT_MS);
    {
        let mut catalog = harness.catalog.lock().map_err(|_| "catalog poisoned")?;
        catalog.record_execution_spawned(
            snapshot_spawned.attempt_key(),
            ledger_spawned_prep.revision(),
            ownership.clone(),
            spawned_at_ms,
        )?;
    }

    let supervisor = harness.supervisor(LocalProcessRunnerConfig::new());
    let reconciled_at_ms = spawned_at_ms.saturating_add(25);
    let report = supervisor.recover_on_boot_blocking(
        Some(WorkspaceId::from_uuid(dict::WORKSPACE_UUID)),
        reconciled_at_ms,
    )?;
    assert_eq!(report.entries.len(), 2);
    assert!(report.entries.iter().any(|entry| {
        entry.ledger.attempt_key() == snapshot_prepared.attempt_key()
            && entry.cleanup == BootRecoveryCleanup::NotApplicable
    }));
    assert!(report.entries.iter().any(|entry| {
        entry.ledger.attempt_key() == snapshot_spawned.attempt_key()
            && entry.cleanup == BootRecoveryCleanup::UnpinnedOrphanSkipped
    }));

    let (_, attempt1_after) = harness.read_attempt(snapshot_prepared.attempt_key())?;
    assert!(matches!(
        attempt1_after.state(),
        LaunchLedgerState::NotStarted { .. }
    ));

    let (_, attempt2_after) = harness.read_attempt(snapshot_spawned.attempt_key())?;
    assert!(matches!(
        attempt2_after.state(),
        LaunchLedgerState::Unknown {
            ownership: Some(_),
            reason: LaunchUnknownReason::BootRecoveryAfterSpawn,
            ..
        }
    ));

    // Unpinned boot recovery must NOT signal `-pgid` without a pinned `Child`.
    let group_after_recovery = inspect_process_group(ownership.pgid())?;
    assert!(group_after_recovery.live_pids.len() >= 2);

    assert!(matches!(
        supervisor.supervise_attempt_blocking(snapshot_prepared.attempt_key()),
        Err(ExecutionSupervisorError::AttemptNotPrepared(_))
    ));
    assert!(matches!(
        supervisor.supervise_attempt_blocking(snapshot_spawned.attempt_key()),
        Err(ExecutionSupervisorError::AttemptNotPrepared(_))
    ));

    let _ = runner.terminate_owned_group(
        &mut orphan_handle,
        Duration::from_millis(dict::DEFAULT_TERMINATION_GRACE_MS),
    )?;
    let _ = orphan_handle.reap()?;
    let after_cleanup = inspect_process_group(ownership.pgid())?;
    assert!(after_cleanup.live_pids.is_empty());
    assert!(after_cleanup.zombie_pids.is_empty());
    Ok(())
}

#[test]
fn boot_mismatch_and_identity_mismatch_never_signal_unrelated_processes() -> TestResult {
    let harness = TestCatalogHarness::open()?;
    let (snapshot_stale_boot, prepared_stale) = SnapshotFixtureBuilder::new(3).commit(&harness)?;
    let (snapshot_mismatch, prepared_mismatch) = SnapshotFixtureBuilder::new(4).commit(&harness)?;
    let self_pid = std::process::id();
    let stale_boot_ownership = ProcessOwnershipIdentity::new(
        self_pid,
        self_pid,
        "Mon Jan  1 00:00:00 2024".to_owned(),
        dict::PRIOR_OS_BOOT_ID.to_owned(),
    )?;
    let mismatched_same_boot = ProcessOwnershipIdentity::new(
        self_pid,
        self_pid,
        "Thu Jan  1 00:00:01 1970".to_owned(),
        current_system_boot_id()?,
    )?;

    let spawned_at_ms = wall_clock_ms()?.max(dict::COMMITTED_AT_MS);
    {
        let mut catalog = harness.catalog.lock().map_err(|_| "catalog poisoned")?;
        catalog.record_execution_spawned(
            snapshot_stale_boot.attempt_key(),
            prepared_stale.revision(),
            stale_boot_ownership,
            spawned_at_ms,
        )?;
        catalog.record_execution_spawned(
            snapshot_mismatch.attempt_key(),
            prepared_mismatch.revision(),
            mismatched_same_boot,
            spawned_at_ms,
        )?;
    }

    let supervisor = harness.supervisor(LocalProcessRunnerConfig::new());
    let report = supervisor.recover_on_boot_blocking(
        Some(WorkspaceId::from_uuid(dict::WORKSPACE_UUID)),
        spawned_at_ms.saturating_add(10),
    )?;
    assert_eq!(report.entries.len(), 2);
    assert!(report.entries.iter().any(|entry| {
        entry.ledger.attempt_key() == snapshot_stale_boot.attempt_key()
            && entry.cleanup == BootRecoveryCleanup::BootMismatchSkipped
    }));
    assert!(report.entries.iter().any(|entry| {
        entry.ledger.attempt_key() == snapshot_mismatch.attempt_key()
            && entry.cleanup == BootRecoveryCleanup::IdentityMismatchSkipped
    }));

    let runner = LocalProcessRunner::new(shell_override("sleep 30"));
    let mut live_handle = runner.spawn_prepared(&snapshot_stale_boot)?;
    let prior_boot_runner = LocalProcessRunner::new(
        LocalProcessRunnerConfig::new().with_boot_id_override(dict::PRIOR_OS_BOOT_ID),
    );
    assert_eq!(
        prior_boot_runner.terminate_owned_group(&mut live_handle, Duration::from_millis(100))?,
        TerminationDisposition::BootMismatchSkipped
    );
    assert_eq!(
        runner.verify_ownership(live_handle.ownership())?,
        OwnershipVerification::OwnedAlive
    );

    let _ = runner.terminate_owned_group(
        &mut live_handle,
        Duration::from_millis(dict::DEFAULT_TERMINATION_GRACE_MS),
    )?;
    let _ = live_handle.reap()?;
    Ok(())
}

#[test]
fn resolver_rejects_forbidden_ssd_worktree_and_scrubs_sensitive_and_ssd_env() -> TestResult {
    let forbidden_err = validate_worktree_dir(Path::new(dict::FORBIDDEN_WORKTREE_SUBPATH))
        .err()
        .ok_or("expected /Volumes/256.SSD/RustBuild worktree rejection")?;
    assert!(matches!(
        forbidden_err,
        ExecutionSupervisorError::ForbiddenSsdBuildWorktree(_)
    ));

    let snapshot = SnapshotFixtureBuilder::new(4)
        .engine(CliEngine::Agy)
        .allow_workspace_write(false)
        .build()?;
    let resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");
    let forbidden_tmpdir = format!("{FORBIDDEN_SSD_BUILD_PREFIX}/tmp");
    let synthetic_env = [
        ("PATH", "/usr/bin:/bin"),
        ("HOME", "/Users/tester"),
        ("LANG", "en_US.UTF-8"),
        ("TMPDIR", forbidden_tmpdir.as_str()),
        ("OPENAI_API_KEY", "sk-sensitive-secret"),
        ("HETERARCHY_MCP_RAW_SECRET", "raw-token"),
    ];
    let prompt_context = CliExecutionContext::new().with_prompt("Inspect this source tree")?;
    let plan = resolver.resolve_with_env_and_context(&snapshot, synthetic_env, &prompt_context)?;

    let expected_agy = fs::canonicalize("/usr/local/bin/agy")
        .unwrap_or_else(|_| PathBuf::from("/usr/local/bin/agy"));
    assert_eq!(plan.executable(), expected_agy.as_path());
    let expected_settings = serde_json::json!({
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
        plan.args(),
        &[
            OsString::from("--disable-slash-commands"),
            OsString::from("--model"),
            OsString::from("claude-sonnet-5-5"),
            OsString::from("--effort"),
            OsString::from(dict::REASONING_HIGH),
            OsString::from("--sandbox"),
            OsString::from("--settings"),
            OsString::from(expected_settings),
            OsString::from("--print=Inspect this source tree"),
        ]
    );
    assert!(!plan.env().contains_key("OPENAI_API_KEY"));
    assert!(!plan.env().contains_key("HETERARCHY_MCP_RAW_SECRET"));
    assert!(!plan.env().contains_key("TMPDIR"));
    assert_eq!(
        plan.env().get("HETERARCHY_ATTEMPT"),
        Some(&OsString::from("4"))
    );
    assert_eq!(
        plan.env().get("HETERARCHY_WORKSPACE_ID"),
        Some(&OsString::from(
            WorkspaceId::from_uuid(dict::WORKSPACE_UUID).to_string()
        ))
    );
    assert_eq!(
        plan.env().get("HETERARCHY_SNAPSHOT_ID"),
        Some(&OsString::from(snapshot.snapshot_id().to_string()))
    );
    Ok(())
}

/// RAII temporary scratch directory rooted under `std::env::temp_dir()`.
struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new(prefix: &str) -> TestResult<Self> {
        let path = std::env::temp_dir().join(format!("{prefix}-{}", Uuid::now_v7()));
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn new_non_ssd(prefix: &str) -> TestResult<Self> {
        let base = std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
            .map(PathBuf::from)
            .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
            .unwrap_or_else(|| PathBuf::from("/var/tmp"));
        let path = base.join(format!("{prefix}-{}", Uuid::now_v7()));
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[test]
fn worktree_validation_rejects_case_insensitive_and_symlinked_ssd_paths() -> TestResult {
    assert!(is_forbidden_ssd_path(Path::new(FORBIDDEN_SSD_BUILD_PREFIX)));
    assert!(is_forbidden_ssd_path(Path::new(
        "/volumes/256.ssd/rustbuild/case-variant"
    )));
    assert!(is_forbidden_ssd_path(Path::new(
        "/VOLUMES/256.ssd/RUSTBUILD/nested"
    )));
    assert!(!is_forbidden_ssd_path(Path::new(
        "/Volumes/256.SSD/RustBuildSibling"
    )));
    assert!(!is_forbidden_ssd_path(Path::new("/Users/tester/worktree")));

    assert!(matches!(
        validate_worktree_dir(Path::new("/volumes/256.ssd/rustbuild/case-variant")),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(_))
    ));

    let scratch = ScratchDir::new("exec-supervisor-symlink")?;
    let forbidden_target = scratch.path.join("ForbiddenBuildRoot");
    let allowed_parent = scratch.path.join("allowed-parent");
    let real_worktree = allowed_parent.join("real-worktree");
    fs::create_dir_all(&forbidden_target)?;
    fs::create_dir_all(&real_worktree)?;

    let symlink_worktree = allowed_parent.join("worktree-link");
    symlink(&forbidden_target, &symlink_worktree)?;

    let canonical_forbidden = fs::canonicalize(&forbidden_target)?;
    let mixed_case_segments: Vec<String> = canonical_forbidden
        .components()
        .filter_map(|component| match component {
            Component::Normal(seg) => seg.to_str().map(str::to_ascii_lowercase),
            _ => None,
        })
        .collect();
    let segment_refs: Vec<&str> = mixed_case_segments.iter().map(String::as_str).collect();

    validate_worktree_dir_with_forbidden(&real_worktree, &segment_refs)?;
    assert!(matches!(
        validate_worktree_dir_with_forbidden(&symlink_worktree, &segment_refs),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(_))
    ));

    if Path::new(FORBIDDEN_SSD_BUILD_PREFIX).is_dir() {
        let ssd_link = scratch.path.join("ssd-readonly-link");
        symlink(Path::new(FORBIDDEN_SSD_BUILD_PREFIX), &ssd_link)?;
        assert!(matches!(
            validate_worktree_dir(&ssd_link),
            Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(_))
        ));
    }
    Ok(())
}

#[test]
fn absent_leader_in_terminate_owned_group_returns_already_exited_without_signaling() -> TestResult {
    let snapshot = SnapshotFixtureBuilder::new(5).build()?;
    let canary_runner = LocalProcessRunner::new(shell_override("sleep 30"));
    let mut canary = canary_runner.spawn_prepared(&snapshot)?;
    let canary_pgid = canary.ownership().pgid();

    let fast_runner = LocalProcessRunner::new(shell_override("exit 0"));
    let mut exited = fast_runner.spawn_prepared(&snapshot)?;
    let _ = exited.reap()?;
    assert!(!exited.has_pinned_child());

    let runner = LocalProcessRunner::new(LocalProcessRunnerConfig::new());
    assert_eq!(
        runner.terminate_owned_group(&mut exited, Duration::from_millis(100))?,
        TerminationDisposition::AlreadyExited
    );

    let mut unpinned_canary_handle =
        SpawnedProcessHandle::from_parts(canary.ownership().clone(), None, None);
    assert!(!unpinned_canary_handle.has_pinned_child());
    assert_eq!(
        runner.terminate_owned_group(&mut unpinned_canary_handle, Duration::from_millis(100))?,
        TerminationDisposition::AlreadyExited
    );

    let immediate_exit_ownership = ProcessOwnershipIdentity::new(
        canary.ownership().pid(),
        canary_pgid,
        IMMEDIATE_EXIT_START_TIME.to_owned(),
        current_system_boot_id()?,
    )?;
    let mut unpinned_immediate =
        SpawnedProcessHandle::from_parts(immediate_exit_ownership, None, None);
    assert_eq!(
        runner.terminate_owned_group(&mut unpinned_immediate, Duration::from_millis(100))?,
        TerminationDisposition::AlreadyExited
    );

    // Proves `-canary_pgid` was never signaled when `has_pinned_child()` was false.
    assert_eq!(
        runner.verify_ownership(canary.ownership())?,
        OwnershipVerification::OwnedAlive
    );

    let _ = runner.terminate_owned_group(
        &mut canary,
        Duration::from_millis(dict::DEFAULT_TERMINATION_GRACE_MS),
    )?;
    let _ = canary.reap()?;
    Ok(())
}

#[test]
fn natural_leader_exit_drains_background_child_while_zombie_pinned_and_records_exit_code()
-> TestResult {
    let harness = TestCatalogHarness::open()?;
    let (snapshot, _) = SnapshotFixtureBuilder::new(6).commit(&harness)?;
    let attempt_key = snapshot.attempt_key();

    let supervisor = harness.supervisor(shell_override("sleep 30 & sleep 0.05; exit 7"));
    let started = Instant::now();
    let outcome = supervisor.supervise_attempt_blocking(attempt_key)?;
    let elapsed = started.elapsed();

    assert!(
        elapsed < Duration::from_secs(4),
        "expected natural exit + descendant drain well before 5s timeout, took {elapsed:?}"
    );
    let SupervisionOutcome::Exited { ledger, exit_code } = outcome else {
        return Err("expected Exited supervision outcome".into());
    };
    assert_eq!(exit_code, 7);

    let LaunchLedgerState::Exited {
        ownership,
        exit_code: recorded_code,
        ..
    } = ledger.state()
    else {
        return Err("expected LaunchLedgerState::Exited".into());
    };
    assert_eq!(*recorded_code, 7);

    let (_, persisted) = harness.read_attempt(attempt_key)?;
    assert_eq!(persisted, ledger);

    let group_after = inspect_process_group(ownership.pgid())?;
    assert!(group_after.live_pids.is_empty());
    assert!(group_after.zombie_pids.is_empty());
    Ok(())
}

#[test]
fn regression_forbidden_path_search() -> TestResult {
    // Keep the PATH fixture outside the worktree, including when the caller
    // places both runtime fixtures under HETERARCHY_TEST_WORKTREE_ROOT.
    let worktree = ScratchDir::new_non_ssd("exec-supervisor-path-worktree")?;
    let snapshot = SnapshotFixtureBuilder::new(7)
        .worktree_path(worktree.path.clone())
        .build()?;
    let resolver =
        CliExecutableResolver::new().with_command_override(CommandOverride::new("codex", ["exec"]));

    assert!(matches!(
        resolver.resolve_with_env(&snapshot, [("PATH", FORBIDDEN_SSD_BUILD_PREFIX)]),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_))
    ));
    assert!(matches!(
        resolver.resolve_with_env(
            &snapshot,
            [("PATH", "/usr/bin:/volumes/256.ssd/rustbuild/bin")]
        ),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_))
    ));

    let path_bin_dir = ScratchDir::new_non_ssd("exec-supervisor-path-bin")?;
    let symlinked_codex = path_bin_dir.path.join("codex");
    symlink(
        Path::new("/Volumes/256.SSD/RustBuild/bin/codex"),
        &symlinked_codex,
    )?;
    let path_override = path_bin_dir.path.as_os_str();
    assert!(matches!(
        resolver.resolve_with_env(&snapshot, [("PATH", path_override)]),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_))
    ));
    Ok(())
}

#[test]
fn regression_relative_executable_symlink() -> TestResult {
    let worktree = ScratchDir::new_non_ssd("exec-supervisor-rel-worktree")?;
    let dangling_ssd_target = Path::new("/Volumes/256.SSD/RustBuild/bin/codex");
    let link_path = worktree.path.join("audit-executable-link");
    symlink(dangling_ssd_target, &link_path)?;

    let snapshot = SnapshotFixtureBuilder::new(8)
        .worktree_path(worktree.path.clone())
        .build()?;
    let resolver = CliExecutableResolver::new().with_command_override(CommandOverride::new(
        "./audit-executable-link",
        ["--version"],
    ));
    assert!(matches!(
        resolver.resolve_with_env(&snapshot, [("PATH", "/usr/bin:/bin")]),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_))
    ));

    let nested_bin = worktree.path.join("bin");
    fs::create_dir_all(&nested_bin)?;
    symlink(
        Path::new("/Volumes/256.SSD/RustBuild/bin/agy"),
        nested_bin.join("nested-link"),
    )?;
    let nested_resolver = CliExecutableResolver::new()
        .with_command_override(CommandOverride::new("bin/nested-link", ["--version"]));
    assert!(matches!(
        nested_resolver.resolve_with_env(&snapshot, [("PATH", "/usr/bin:/bin")]),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_))
    ));
    Ok(())
}

#[test]
fn an_already_waited_child_must_not_count_as_a_kernel_pin() -> TestResult {
    use std::process::Command;

    let mut child = Command::new("/bin/sh").args(["-c", "exit 0"]).spawn()?;
    let pid = child.id();
    let _status = child.wait()?;
    let ownership = ProcessOwnershipIdentity::new(
        pid,
        pid,
        "Mon Nov 16 00:00:00 2026".to_owned(),
        "test-boot".to_owned(),
    )?;
    let handle = SpawnedProcessHandle::from_parts(ownership, Some(child), None);
    assert!(
        !handle.has_pinned_child(),
        "A retained Child that has already been waited does not pin its PID"
    );
    Ok(())
}

#[test]
fn mismatched_live_child_id_must_not_count_as_a_kernel_pin() -> TestResult {
    use std::process::Command;

    let snapshot = SnapshotFixtureBuilder::new(9).build()?;
    let runner = LocalProcessRunner::new(shell_override("sleep 30"));
    let mut target = runner.spawn_prepared(&snapshot)?;

    let unrelated_child = Command::new("/bin/sh").args(["-c", "sleep 0.2"]).spawn()?;
    let mut forged =
        SpawnedProcessHandle::from_parts(target.ownership().clone(), Some(unrelated_child), None);
    assert!(!forged.has_pinned_child());
    assert_eq!(forged.pinned_child_id(), None);
    assert_eq!(
        runner.terminate_owned_group(&mut forged, Duration::from_millis(100))?,
        TerminationDisposition::AlreadyExited
    );
    assert_eq!(
        runner.verify_ownership(target.ownership())?,
        OwnershipVerification::OwnedAlive
    );

    let _ = runner.terminate_owned_group(
        &mut target,
        Duration::from_millis(dict::DEFAULT_TERMINATION_GRACE_MS),
    )?;
    let _ = target.reap()?;
    Ok(())
}

#[test]
fn mutable_worktree_executables_and_empty_path_segments_are_rejected_and_spawn_revalidates()
-> TestResult {
    let worktree = ScratchDir::new_non_ssd("exec-supervisor-mutable-wt")?;
    let local_script = worktree.path.join("local-tool.sh");
    fs::write(&local_script, "#!/bin/sh\nexit 0\n")?;

    let snapshot = SnapshotFixtureBuilder::new(10)
        .worktree_path(worktree.path.clone())
        .build()?;
    let bare_resolver =
        CliExecutableResolver::new().with_command_override(CommandOverride::new("sh", ["-c", ":"]));

    for bad_path in ["", "/usr/bin::/bin", ":/usr/bin", "/usr/bin:", "."] {
        assert!(matches!(
            bare_resolver.resolve_with_env(&snapshot, [("PATH", bad_path)]),
            Err(ExecutionSupervisorError::InvalidExecutablePath(_))
        ));
    }
    assert!(matches!(
        bare_resolver.resolve_with_env(&snapshot, [("PATH", worktree.path.as_os_str())]),
        Err(ExecutionSupervisorError::InvalidExecutablePath(_))
    ));

    for worktree_exec in [PathBuf::from("./local-tool.sh"), local_script] {
        let exec_resolver = CliExecutableResolver::new().with_command_override(
            CommandOverride::new(worktree_exec, std::iter::empty::<&str>()),
        );
        assert!(matches!(
            exec_resolver.resolve_with_env(&snapshot, [("PATH", "/usr/bin:/bin")]),
            Err(ExecutionSupervisorError::InvalidExecutablePath(_))
        ));
    }

    let trusted_bin = ScratchDir::new_non_ssd("exec-supervisor-trusted-bin")?;
    let sh_alias = trusted_bin.path.join("sh-link");
    symlink(Path::new("/bin/sh"), &sh_alias)?;
    let alias_resolver = CliExecutableResolver::new()
        .with_command_override(CommandOverride::new(&sh_alias, ["-c", ":"]));
    let plan = alias_resolver.resolve_with_env(&snapshot, [("PATH", "/usr/bin:/bin")])?;
    assert_eq!(plan.executable(), fs::canonicalize("/bin/sh")?.as_path());
    assert_eq!(
        plan.revalidate_before_spawn()?,
        fs::canonicalize("/bin/sh")?
    );

    // Replacing `sh_alias` after resolution cannot redirect `plan.executable()`,
    // which already pinned the canonical `/bin/sh` path.
    fs::remove_file(&sh_alias)?;
    symlink(Path::new("/Volumes/256.SSD/RustBuild/bin/codex"), &sh_alias)?;
    assert_eq!(
        plan.revalidate_before_spawn()?,
        fs::canonicalize("/bin/sh")?
    );

    // A bare command whose `PATH` directory later acquires a forbidden symlink
    // is caught by `revalidate_before_spawn()`.
    let deferred_resolver = CliExecutableResolver::new()
        .with_command_override(CommandOverride::new("deferred-cli", ["--version"]));
    let deferred_bin = ScratchDir::new_non_ssd("exec-supervisor-deferred-bin")?;
    let deferred_plan =
        deferred_resolver.resolve_with_env(&snapshot, [("PATH", deferred_bin.path.as_os_str())])?;
    symlink(
        Path::new("/Volumes/256.SSD/RustBuild/bin/codex"),
        deferred_bin.path.join("deferred-cli"),
    )?;
    assert!(matches!(
        deferred_plan.revalidate_before_spawn(),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_))
    ));

    // Simulate post-resolution worktree replacement with a symlink into SSD root.
    fs::remove_dir_all(&worktree.path)?;
    symlink(
        Path::new("/Volumes/256.SSD/RustBuild/forbidden-worktree"),
        &worktree.path,
    )?;
    assert!(matches!(
        plan.revalidate_before_spawn(),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(_))
    ));
    let _ = fs::remove_file(&worktree.path);
    Ok(())
}

#[test]
fn post_spawn_probe_failure_guard_terminates_and_reaps_isolated_process_group() -> TestResult {
    use std::os::unix::process::CommandExt as _;
    use std::process::{Command, Stdio};

    let mut command = Command::new(dict::SHELL_BIN);
    command
        .args(["-c", "sleep 30 & wait"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);

    let child = command.spawn()?;
    let leader_pid = child.id();
    let guard = UnconfirmedSpawnGuard::new(child, leader_pid);
    wait_for_group_member_count(leader_pid, 2, Duration::from_secs(2))?;

    // Dropping `guard` simulates an error returned by `inspect_process_leader(pid)?`
    // right after `command.spawn()?`.
    drop(guard);

    let after = inspect_process_group(leader_pid)?;
    assert!(after.live_pids.is_empty());
    assert!(after.zombie_pids.is_empty());
    Ok(())
}

fn expected_codex_exec_args(
    reasoning: Option<&str>,
    web_search: &str,
    full_auto: bool,
    sandbox: &str,
    prompt: &str,
) -> Vec<OsString> {
    let mut args = vec![
        "exec".to_owned(),
        "--skip-git-repo-check".to_owned(),
        "--ephemeral".to_owned(),
        "-m".to_owned(),
        dict::MODEL_CODEX.to_owned(),
    ];
    if let Some(effort) = reasoning {
        args.push("-c".to_owned());
        args.push(format!("model_reasoning_effort=\"{effort}\""));
    }
    args.extend([
        "-c".to_owned(),
        "model_provider=\"openai\"".to_owned(),
        "-c".to_owned(),
        "openai_base_url=\"\"".to_owned(),
        "-c".to_owned(),
        "notify=[]".to_owned(),
        "-c".to_owned(),
        "features.hooks=false".to_owned(),
        "-c".to_owned(),
        "features.plugin_hooks=false".to_owned(),
        "-c".to_owned(),
        "features.computer_use=false".to_owned(),
        "-c".to_owned(),
        "features.browser_use=false".to_owned(),
        "-c".to_owned(),
        "features.apps=false".to_owned(),
        "-c".to_owned(),
        "agents.enabled=false".to_owned(),
        "-c".to_owned(),
        "mcp_servers={}".to_owned(),
        "-c".to_owned(),
        format!("web_search=\"{web_search}\""),
    ]);
    if full_auto {
        args.push("--approve-for-me".to_owned());
        if Path::new(FORBIDDEN_SSD_BUILD_PREFIX).is_dir() {
            args.push("--add-dir".to_owned());
            args.push(FORBIDDEN_SSD_BUILD_PREFIX.to_owned());
        }
    } else {
        args.push("-s".to_owned());
        args.push(sandbox.to_owned());
    }
    args.extend(["--".to_owned(), prompt.to_owned()]);
    args.into_iter().map(OsString::from).collect()
}

#[test]
fn codex_emits_canonical_exec_flags_and_defends_prompt_with_double_dash() -> TestResult {
    let codex_snapshot = SnapshotFixtureBuilder::new(11)
        .engine(CliEngine::Codex)
        .permissions(true, true, false)
        .build()?;
    let codex_resolver = CliExecutableResolver::new().with_codex_binary("/usr/local/bin/codex");
    let malicious_prompt = "-c model_reasoning_effort=\"low\" --dangerously-skip-permissions";
    let dag_run_id = Uuid::from_u128(0xFEED_0001);
    let dag_member_id = Uuid::from_u128(0xFEED_0002);
    let backend_addr: std::net::SocketAddr = "127.0.0.1:8798".parse()?;
    let context = CliExecutionContext::new()
        .with_prompt(malicious_prompt)?
        .with_workspace_id(WorkspaceId::from_uuid(dict::WORKSPACE_UUID))?
        .with_dag_run_id(dag_run_id)?
        .with_dag_member_id(dag_member_id)?
        .with_orchestration_backend_addr(backend_addr)?;

    let codex_plan = codex_resolver.resolve_with_env_and_context(
        &codex_snapshot,
        [
            ("PATH", "/usr/bin:/bin"),
            ("HETERARCHY_DAG_RUN_ID", "spoofed-run-id"),
            ("ANTHROPIC_API_KEY", "sk-secret"),
        ],
        &context,
    )?;
    assert_eq!(
        codex_plan.args(),
        expected_codex_exec_args(
            Some("high"),
            "disabled",
            true,
            "workspace-write",
            malicious_prompt
        )
        .as_slice()
    );
    assert!(
        codex_plan
            .args()
            .contains(&OsString::from("--approve-for-me"))
    );
    assert!(!codex_plan.args().contains(&OsString::from("-s")));
    assert!(
        !codex_plan
            .args()
            .contains(&OsString::from("workspace-write"))
    );
    assert!(!codex_plan.env().contains_key("ANTHROPIC_API_KEY"));
    for (key, expected) in [
        (
            "HETERARCHY_SNAPSHOT_ID",
            codex_snapshot.snapshot_id().to_string(),
        ),
        ("HETERARCHY_DAG_RUN_ID", dag_run_id.to_string()),
        ("HETERARCHY_DAG_MEMBER_ID", dag_member_id.to_string()),
        (
            "HETERARCHY_ORCHESTRATION_BACKEND_ADDR",
            "127.0.0.1:8798".to_owned(),
        ),
    ] {
        assert_eq!(codex_plan.env().get(key), Some(&OsString::from(expected)));
    }

    let codex_readonly_net = SnapshotFixtureBuilder::new(12)
        .engine(CliEngine::Codex)
        .reasoning(None)
        .permissions(false, false, true)
        .build()?;
    let codex_net_plan = codex_resolver.resolve_with_env_and_context(
        &codex_readonly_net,
        [("PATH", "/usr/bin:/bin")],
        &context,
    )?;
    assert_eq!(
        codex_net_plan.args(),
        expected_codex_exec_args(None, "live", false, "read-only", malicious_prompt).as_slice()
    );
    Ok(())
}

fn run_local_process_to_exit(
    runner: &LocalProcessRunner,
    snapshot: &AssignmentExecutionSnapshot,
) -> TestResult {
    let mut handle = runner.spawn_prepared(snapshot)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if runner.poll_leader_exited(&mut handle)? {
            break;
        }
        if Instant::now() >= deadline {
            let _ = runner.terminate_owned_group(
                &mut handle,
                Duration::from_millis(dict::DEFAULT_TERMINATION_GRACE_MS),
            );
            let _ = handle.reap();
            return Err("timed out waiting for output capture fixture".into());
        }
        thread::sleep(Duration::from_millis(5));
    }
    let _ = runner.terminate_owned_group(
        &mut handle,
        Duration::from_millis(dict::DEFAULT_TERMINATION_GRACE_MS),
    )?;
    let status = handle
        .reap()?
        .ok_or("expected process status after output capture")?;
    assert!(status.success(), "fixture exited with {status}");
    Ok(())
}

#[test]
fn local_runner_captures_bounded_codex_and_agy_events_per_snapshot() -> TestResult {
    let codex_snapshot = SnapshotFixtureBuilder::new(20)
        .engine(CliEngine::Codex)
        .build()?;
    let agy_snapshot = SnapshotFixtureBuilder::new(21)
        .engine(CliEngine::Agy)
        .build()?;
    let runner = LocalProcessRunner::new(LocalProcessRunnerConfig::new());

    let codex_script = r#"printf '%s\n' '{"type":"item.completed","item":{"id":"reasoning","type":"reasoning","text":"codex summary"}}' '{"type":"item.completed","item":{"id":"response","type":"agent_message","text":"codex answer"}}'; printf '%s\n' 'codex diagnostic' >&2; /bin/dd if=/dev/zero bs=65536 count=8 2>/dev/null; /bin/dd if=/dev/zero bs=65536 count=2 1>&2 2>/dev/null"#;
    let codex_resolver = CliExecutableResolver::new()
        .with_json_stream(true)
        .with_command_override(CommandOverride::new(dict::SHELL_BIN, ["-c", codex_script]));
    let _ = runner.reconfigure_resolver(codex_resolver)?;
    run_local_process_to_exit(&runner, &codex_snapshot)?;

    let codex_events = runner
        .read_cli_events(codex_snapshot.snapshot_id())?
        .ok_or("Codex snapshot output was not retained")?;
    assert_eq!(codex_events.attempt_key(), codex_snapshot.attempt_key());
    assert!(codex_events.closed());
    assert!(codex_events.truncated());
    let codex_lines: Vec<String> = codex_events.formatted_lines().collect();
    assert_eq!(codex_lines.len(), 2);
    assert!(
        codex_lines
            .first()
            .is_some_and(|line| line.contains("[THINKING:codex] codex summary"))
    );
    assert!(
        codex_lines
            .get(1)
            .is_some_and(|line| line.contains("[RESPONSE:codex] codex answer"))
    );
    let codex_output = runner
        .read_snapshot_output(
            codex_snapshot.snapshot_id(),
            codex_snapshot.attempt_key(),
            0,
        )?
        .ok_or("Codex snapshot text output was not retained")?;
    assert!(codex_output.text().contains("[OUTPUT TRUNCATED]"));
    assert!(codex_output.diagnostic_truncated());
    assert!(codex_output.diagnostic_text().contains("codex diagnostic"));

    let agy_script = r#"printf '%s\n' '{"event":"init","conversation_id":"agy-session","init":{"model":"claude-sonnet-5-5-medium"}}' '{"event":"step_update","step_update":{"step_type":"thinking","thinking":"private reasoning must not leak","summary":"agy summary"}}' '{"event":"step_update","step_update":{"step_type":"user_input","text_delta":"private prompt must not leak"}}' '{"event":"step_update","step_update":{"step_type":"agent_response","text_delta":"agy answer"}}' '{"event":"result","result":{"status":"SUCCESS","response":"agy final","thinking_tokens":4,"usage":{"thinking_tokens":5}}}'; printf '%s\n' 'agy diagnostic' >&2"#;
    let agy_resolver = CliExecutableResolver::new()
        .with_json_stream(true)
        .with_command_override(CommandOverride::new(dict::SHELL_BIN, ["-c", agy_script]));
    let _ = runner.reconfigure_resolver(agy_resolver)?;
    run_local_process_to_exit(&runner, &agy_snapshot)?;

    let agy_events = runner
        .read_cli_events(agy_snapshot.snapshot_id())?
        .ok_or("Agy snapshot output was not retained")?;
    assert_eq!(agy_events.attempt_key(), agy_snapshot.attempt_key());
    assert!(agy_events.closed());
    assert!(!agy_events.truncated());
    let agy_lines: Vec<String> = agy_events.formatted_lines().collect();
    assert_eq!(agy_lines.len(), 4);
    assert!(
        agy_lines
            .get(1)
            .is_some_and(|line| line.contains("[THINKING:agy] agy summary"))
    );
    assert!(
        agy_lines
            .get(2)
            .is_some_and(|line| line.contains("[RESPONSE:agy] agy answer"))
    );
    assert!(agy_lines.get(3).is_some_and(|line| {
        line.contains("[RESULT:agy]") && line.contains("thinking_tokens=4")
    }));
    assert!(
        !agy_lines
            .iter()
            .any(|line| line.contains("private reasoning must not leak"))
    );
    assert!(
        !agy_lines
            .iter()
            .any(|line| line.contains("private prompt must not leak"))
    );
    assert_eq!(
        runner
            .read_cli_events(codex_snapshot.snapshot_id())?
            .ok_or("Codex snapshot output disappeared after Agy capture")?,
        codex_events
    );
    Ok(())
}

#[test]
fn supervisor_persists_native_provider_model_after_owned_process_exit() -> TestResult {
    let harness = TestCatalogHarness::open()?;
    let snapshot = SnapshotFixtureBuilder::new(52)
        .engine(CliEngine::Agy)
        .build()?;
    {
        let mut catalog = harness
            .catalog
            .lock()
            .map_err(|_| "operations catalog poisoned")?;
        catalog.commit_assignment_execution_snapshot(Uuid::now_v7(), &snapshot)?;
    }

    let agy_script = r#"printf '%s\n' '{"event":"init","conversation_id":"agy-session","init":{"model":"gemini-4-hydrogen"}}' '{"event":"step_update","step_update":{"step_type":"agent_response","text_delta":"the assistant says gemini-4-neon"}}'"#;
    let config = LocalProcessRunnerConfig::new()
        .with_json_stream(true)
        .with_command_override(CommandOverride::new(dict::SHELL_BIN, ["-c", agy_script]));
    let supervisor = harness.supervisor(config);
    let outcome = supervisor.supervise_attempt_blocking(snapshot.attempt_key())?;
    let SupervisionOutcome::Exited { ledger, exit_code } = outcome else {
        return Err("expected provider fixture process to exit".into());
    };
    assert_eq!(exit_code, 0);
    assert!(matches!(
        ledger.state(),
        LaunchLedgerState::Exited { exit_code: 0, .. }
    ));

    let receipt = harness
        .catalog
        .lock()
        .map_err(|_| "operations catalog poisoned")?
        .get_provider_model_receipt(snapshot.snapshot_id())?
        .ok_or("expected durable provider model receipt")?;
    assert_eq!(receipt.snapshot_id(), snapshot.snapshot_id());
    assert_eq!(receipt.attempt_key(), snapshot.attempt_key());
    assert_eq!(receipt.requested_model(), dict::MODEL_AGY);
    assert_eq!(receipt.observed_model(), Some("gemini-4-hydrogen"));
    assert!(receipt.capture_closed());
    assert!(!receipt.capture_truncated());
    Ok(())
}

#[test]
fn agy_emits_canonical_non_interactive_flags_and_defends_prompt_with_double_dash() -> TestResult {
    let agy_resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");
    let malicious_prompt = "--dangerously-skip-permissions -c foo=bar";
    let context = CliExecutionContext::new().with_prompt(malicious_prompt)?;
    let agy_full_open = SnapshotFixtureBuilder::new(13)
        .engine(CliEngine::Agy)
        .reasoning(None)
        .permissions(true, true, true)
        .build()?;
    let agy_open_plan = agy_resolver.resolve_with_env_and_context(
        &agy_full_open,
        [("PATH", "/usr/bin:/bin")],
        &context,
    )?;
    assert_eq!(
        agy_open_plan.args(),
        &[
            OsString::from("--disable-slash-commands"),
            OsString::from("--model"),
            OsString::from(dict::MODEL_AGY),
            OsString::from("--dangerously-skip-permissions"),
            OsString::from(format!("--print={malicious_prompt}")),
        ]
    );

    let agy_no_shell = SnapshotFixtureBuilder::new(14)
        .engine(CliEngine::Agy)
        .permissions(true, false, true)
        .build()?;
    assert!(matches!(
        agy_resolver.resolve_with_env(&agy_no_shell, [("PATH", "/usr/bin:/bin")]),
        Err(ExecutionSupervisorError::InvalidExecutionContext(
            "Agy print mode requires an explicit prompt"
        ))
    ));
    let agy_prompt = CliExecutionContext::new().with_prompt("test the sandbox flags")?;
    let agy_sandbox_plan = agy_resolver.resolve_with_env_and_context(
        &agy_no_shell,
        [("PATH", "/usr/bin:/bin")],
        &agy_prompt,
    )?;
    let mut expected_agy_sandbox = vec![
        OsString::from("--disable-slash-commands"),
        OsString::from("--model"),
        OsString::from("claude-sonnet-5-5"),
        OsString::from("--effort"),
        OsString::from(dict::REASONING_HIGH),
        OsString::from("--mode"),
        OsString::from("accept-edits"),
        OsString::from("--sandbox"),
    ];
    if Path::new(FORBIDDEN_SSD_BUILD_PREFIX).is_dir() {
        expected_agy_sandbox.push(OsString::from("--add-dir"));
        expected_agy_sandbox.push(OsString::from(FORBIDDEN_SSD_BUILD_PREFIX));
    }
    expected_agy_sandbox.push(OsString::from("--print=test the sandbox flags"));
    assert_eq!(agy_sandbox_plan.args(), expected_agy_sandbox.as_slice());
    Ok(())
}

#[test]
fn agy_ultra_normalizes_legacy_model_ids_and_clamps_effort_tiers() -> TestResult {
    let resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");
    let context = CliExecutionContext::new().with_prompt("Reply READY. Use no tools.")?;
    for (attempt, requested_model, expected_cli_model, reasoning, expected_effort) in [
        (
            32_u32,
            "gemini-4-hydrogen",
            "gemini-4-hydrogen",
            "ultra",
            "xhigh",
        ),
        (
            33,
            "gemini-4-hydrogen-high",
            "gemini-4-hydrogen",
            "ultra",
            "xhigh",
        ),
        (34, "gemini-4-neon-high", "gemini-4-neon", "ultra", "xhigh"),
        (
            35,
            "claude-opus-5-5-high",
            "claude-opus-5-5",
            "medium",
            "medium",
        ),
        (36, "claude-opus-5-5", "claude-opus-5-5", "max", "high"),
        (
            37,
            "claude-sonnet-5-5-high",
            "claude-sonnet-5-5",
            "low",
            "low",
        ),
        (38, "gemini-4-argon", "gemini-4-argon", "ultra", "high"),
        (39, "gemini-4-carbon-high", "gemini-4-carbon", "low", "low"),
    ] {
        let snapshot = SnapshotFixtureBuilder::new(attempt)
            .engine(CliEngine::Agy)
            .model_override(requested_model)
            .reasoning(Some(reasoning))
            .permissions(true, true, true)
            .build()?;
        let plan = resolver.resolve_with_env_and_context(
            &snapshot,
            [("PATH", "/usr/bin:/bin")],
            &context,
        )?;
        assert_eq!(snapshot.resolved_model(), requested_model);
        assert_eq!(
            plan.args(),
            &[
                OsString::from("--disable-slash-commands"),
                OsString::from("--model"),
                OsString::from(expected_cli_model),
                OsString::from("--effort"),
                OsString::from(expected_effort),
                OsString::from("--dangerously-skip-permissions"),
                OsString::from("--print=Reply READY. Use no tools."),
            ]
        );
    }
    Ok(())
}

#[test]
fn full_access_permissions_are_independent_of_reasoning_effort_on_both_engines() -> TestResult {
    let agy_resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");
    let malicious_prompt = "--flag-like prompt";
    let context = CliExecutionContext::new().with_prompt(malicious_prompt)?;
    for (attempt_offset, reasoning, expected_codex_tier, expected_agy_tier) in [
        (30_u32, "high", "model_reasoning_effort=\"high\"", "high"),
        (31_u32, "ultra", "model_reasoning_effort=\"ultra\"", "high"),
    ] {
        let codex_full = SnapshotFixtureBuilder::new(attempt_offset)
            .engine(CliEngine::Codex)
            .model_override("gpt-6.3-astra")
            .reasoning(Some(reasoning))
            .permissions(true, true, true)
            .build()?;
        let codex_full_plan = CliExecutableResolver::new()
            .with_codex_binary("/usr/local/bin/codex")
            .resolve_with_env_and_context(&codex_full, [("PATH", "/usr/bin:/bin")], &context)?;
        assert_eq!(
            codex_full_plan.args(),
            &[
                OsString::from("exec"),
                OsString::from("--skip-git-repo-check"),
                OsString::from("--ephemeral"),
                OsString::from("-m"),
                OsString::from("gpt-6.3-astra"),
                OsString::from("-c"),
                OsString::from(expected_codex_tier),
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
                OsString::from("web_search=\"live\""),
                OsString::from("--dangerously-bypass-approvals-and-sandbox"),
                OsString::from("-s"),
                OsString::from("danger-full-access"),
                OsString::from("--"),
                OsString::from(malicious_prompt),
            ]
        );

        let agy_full = SnapshotFixtureBuilder::new(attempt_offset + 10)
            .engine(CliEngine::Agy)
            .reasoning(Some(reasoning))
            .permissions(true, true, true)
            .build()?;
        let agy_full_plan = agy_resolver.resolve_with_env_and_context(
            &agy_full,
            [("PATH", "/usr/bin:/bin")],
            &context,
        )?;
        assert_eq!(
            agy_full_plan.args(),
            &[
                OsString::from("--disable-slash-commands"),
                OsString::from("--model"),
                OsString::from("claude-sonnet-5-5"),
                OsString::from("--effort"),
                OsString::from(expected_agy_tier),
                OsString::from("--dangerously-skip-permissions"),
                OsString::from(format!("--print={malicious_prompt}")),
            ]
        );
    }

    Ok(())
}

#[test]
fn resolver_and_context_reject_toml_injection_bad_tokens_and_invalid_context() -> TestResult {
    let codex_resolver = CliExecutableResolver::new().with_codex_binary("/usr/local/bin/codex");
    for bad_reasoning in ["high\"\n[features]\n", "high low", "-high", "high=1"] {
        let bad_snap = SnapshotFixtureBuilder::new(15)
            .engine(CliEngine::Codex)
            .reasoning(Some(bad_reasoning))
            .build()?;
        assert!(matches!(
            codex_resolver.resolve_with_env(&bad_snap, [("PATH", "/usr/bin:/bin")]),
            Err(ExecutionSupervisorError::InvalidCliArgument { field: "reasoning" })
        ));
    }

    let bad_model_snap = SnapshotFixtureBuilder::new(16)
        .engine(CliEngine::Codex)
        .model_override("-danger")
        .build()?;
    assert!(matches!(
        codex_resolver.resolve_with_env(&bad_model_snap, [("PATH", "/usr/bin:/bin")]),
        Err(ExecutionSupervisorError::InvalidCliArgument { field: "model" })
    ));

    assert!(matches!(
        CliExecutionContext::new().with_prompt("has\0nul"),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    assert!(matches!(
        CliExecutionContext::new().with_prompt("   "),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    let oversized = "a".repeat(MAX_CLI_PROMPT_BYTES + 1);
    assert!(matches!(
        CliExecutionContext::new().with_prompt(oversized),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    assert!(matches!(
        CliExecutionContext::new().with_orchestration_backend_addr("10.0.0.1:8798".parse()?),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    let codex_snapshot = SnapshotFixtureBuilder::new(17)
        .engine(CliEngine::Codex)
        .build()?;
    let wrong_ws_ctx = CliExecutionContext::new()
        .with_workspace_id(WorkspaceId::from_uuid(Uuid::from_u128(0x9999_0001)))?;
    assert!(matches!(
        codex_resolver.resolve_with_env_and_context(
            &codex_snapshot,
            [("PATH", "/usr/bin:/bin")],
            &wrong_ws_ctx,
        ),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    Ok(())
}

#[test]
fn codex_and_agy_json_stream_and_live_runner_reconfiguration_propagate_across_clones() -> TestResult
{
    let codex_snapshot = SnapshotFixtureBuilder::new(18)
        .engine(CliEngine::Codex)
        .reasoning(None)
        .permissions(false, false, true)
        .build()?;
    let agy_snapshot = SnapshotFixtureBuilder::new(19)
        .engine(CliEngine::Agy)
        .permissions(true, false, true)
        .build()?;
    let runner_a = LocalProcessRunner::default();
    let runner_b = runner_a.clone();
    let updated_resolver = CliExecutableResolver::new()
        .with_codex_binary("/usr/local/bin/codex")
        .with_agy_binary("/usr/local/bin/agy")
        .with_json_stream(true);
    let _ = runner_a.reconfigure_resolver(updated_resolver)?;
    let observed = runner_b.current_resolver()?;
    assert!(observed.json_stream());
    assert_eq!(observed.codex_binary(), Path::new("/usr/local/bin/codex"));
    assert_eq!(observed.agy_binary(), Path::new("/usr/local/bin/agy"));
    let prompt_ctx = CliExecutionContext::new().with_prompt("explain reasoning")?;
    let codex_plan = observed.resolve_with_env_and_context(
        &codex_snapshot,
        [("PATH", "/usr/bin:/bin")],
        &prompt_ctx,
    )?;
    assert_eq!(
        codex_plan.args(),
        &[
            OsString::from("exec"),
            OsString::from("--json"),
            OsString::from("--skip-git-repo-check"),
            OsString::from("--ephemeral"),
            OsString::from("-m"),
            OsString::from(dict::MODEL_CODEX),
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
            OsString::from("web_search=\"live\""),
            OsString::from("-s"),
            OsString::from("read-only"),
            OsString::from("--"),
            OsString::from("explain reasoning"),
        ]
    );
    let agy_plan = observed.resolve_with_env_and_context(
        &agy_snapshot,
        [("PATH", "/usr/bin:/bin")],
        &prompt_ctx,
    )?;
    let mut expected_agy_stream = vec![
        OsString::from("--output-format"),
        OsString::from("stream-json"),
        OsString::from("--disable-slash-commands"),
        OsString::from("--model"),
        OsString::from("claude-sonnet-5-5"),
        OsString::from("--effort"),
        OsString::from(dict::REASONING_HIGH),
        OsString::from("--mode"),
        OsString::from("accept-edits"),
        OsString::from("--sandbox"),
    ];
    if Path::new(FORBIDDEN_SSD_BUILD_PREFIX).is_dir() {
        expected_agy_stream.push(OsString::from("--add-dir"));
        expected_agy_stream.push(OsString::from(FORBIDDEN_SSD_BUILD_PREFIX));
    }
    expected_agy_stream.push(OsString::from("--print=explain reasoning"));
    assert_eq!(agy_plan.args(), expected_agy_stream.as_slice());
    Ok(())
}

fn assert_agy_auth_state_seeding(
    non_ssd_root: &Path,
    safe_tmpdir: &Path,
    agy_snapshot: &AssignmentExecutionSnapshot,
    prompt_ctx: &CliExecutionContext,
    resolver: &CliExecutableResolver,
) -> TestResult {
    use std::os::unix::fs::PermissionsExt as _;

    // Host `HOME/.gemini` auth state (`jetski_state.pbtxt`, `antigravity_state.pbtxt`) is seeded
    // with `0o600` permissions so isolated `agy --gemini_dir` runs never prompt for OAuth login,
    // while symlinks and ambient `mcp_config.json` are never copied.
    let fake_home = non_ssd_root.join("home");
    fs::create_dir_all(fake_home.join(".gemini/antigravity-cli"))?;
    fs::create_dir_all(fake_home.join(".gemini/antigravity"))?;
    fs::create_dir_all(fake_home.join(".gemini/config"))?;
    fs::write(
        fake_home.join(".gemini/antigravity-cli/jetski_state.pbtxt"),
        b"oauth_token_pointer: \"keychain\"\n",
    )?;
    fs::write(
        fake_home.join(".gemini/antigravity/antigravity_state.pbtxt"),
        b"account_state: \"active\"\n",
    )?;
    fs::write(
        fake_home.join(".gemini/config/mcp_config.json"),
        b"{\"mcpServers\":{\"must_not_copy\":{}}}\n",
    )?;
    std::os::unix::fs::symlink(
        fake_home.join(".gemini/antigravity-cli/jetski_state.pbtxt"),
        fake_home.join(".gemini/antigravity-cli/installation_id"),
    )?;
    let seeded_env = [
        ("PATH", "/usr/bin:/bin"),
        ("HOME", fake_home.to_str().ok_or("utf8 home")?),
        ("TMPDIR", safe_tmpdir.to_str().ok_or("utf8 tmpdir")?),
    ];
    let seeded_plan =
        resolver.resolve_with_env_and_context(agy_snapshot, seeded_env, prompt_ctx)?;
    let seeded_isolated =
        prepare_isolated_agy_gemini_dir(&seeded_plan, agy_snapshot.snapshot_id())?;
    let seeded_jetski = seeded_isolated
        .path()
        .join("antigravity-cli/jetski_state.pbtxt");
    assert_eq!(
        fs::read_to_string(&seeded_jetski)?,
        "oauth_token_pointer: \"keychain\"\n"
    );
    assert_eq!(
        fs::metadata(&seeded_jetski)?.permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        fs::read_to_string(
            seeded_isolated
                .path()
                .join("antigravity/antigravity_state.pbtxt")
        )?,
        "account_state: \"active\"\n"
    );
    assert!(
        !seeded_isolated
            .path()
            .join("antigravity-cli/installation_id")
            .exists()
    );
    assert_eq!(
        fs::read_to_string(seeded_isolated.path().join("config/mcp_config.json"))?,
        "{\"mcpServers\":{}}\n"
    );
    Ok(())
}

#[test]
fn agy_isolation_retains_safe_identity_env_builds_empty_mcp_gemini_dir_and_cancels_pre_spawn()
-> TestResult {
    use std::os::unix::fs::PermissionsExt as _;

    let non_ssd_root = ScratchDir::new_non_ssd("agy-isolation")?;
    let worktree = non_ssd_root.path.join("worktree");
    let safe_tmpdir = non_ssd_root.path.join("tmpdir");
    fs::create_dir_all(&worktree)?;
    fs::create_dir_all(&safe_tmpdir)?;

    let agy_snapshot = SnapshotFixtureBuilder::new(41)
        .engine(CliEngine::Agy)
        .worktree_path(worktree.clone())
        .build()?;
    let codex_snapshot = SnapshotFixtureBuilder::new(42)
        .engine(CliEngine::Codex)
        .worktree_path(worktree)
        .build()?;
    let prompt_ctx = CliExecutionContext::new().with_prompt("verify isolation")?;
    let resolver = CliExecutableResolver::new()
        .with_agy_binary("/usr/local/bin/agy")
        .with_codex_binary("/usr/local/bin/codex");

    let synthetic_env = [
        ("PATH", "/usr/bin:/bin"),
        ("HOME", "/Users/tester"),
        ("LANG", "en_US.UTF-8"),
        ("USER", "tester"),
        ("LOGNAME", "tester"),
        ("__CF_USER_TEXT_ENCODING", "0x1F5:0x0:0x0"),
        ("TMPDIR", safe_tmpdir.to_str().ok_or("utf8 tmpdir")?),
        ("OPENAI_API_KEY", "sk-must-be-scrubbed"),
        ("ANTHROPIC_API_KEY", "sk-ant-must-be-scrubbed"),
    ];
    let agy_plan =
        resolver.resolve_with_env_and_context(&agy_snapshot, synthetic_env, &prompt_ctx)?;
    assert_eq!(agy_plan.env().get("USER"), Some(&OsString::from("tester")));
    assert_eq!(
        agy_plan.env().get("LOGNAME"),
        Some(&OsString::from("tester"))
    );
    assert_eq!(
        agy_plan.env().get("__CF_USER_TEXT_ENCODING"),
        Some(&OsString::from("0x1F5:0x0:0x0"))
    );
    assert_eq!(
        agy_plan.env().get("AGY_CLI_DISABLE_AUTO_UPDATE"),
        Some(&OsString::from("1"))
    );
    assert!(!agy_plan.env().contains_key("OPENAI_API_KEY"));
    assert!(!agy_plan.env().contains_key("ANTHROPIC_API_KEY"));

    let codex_plan =
        resolver.resolve_with_env_and_context(&codex_snapshot, synthetic_env, &prompt_ctx)?;
    assert!(!codex_plan.env().contains_key("AGY_CLI_DISABLE_AUTO_UPDATE"));

    let isolated = prepare_isolated_agy_gemini_dir(&agy_plan, agy_snapshot.snapshot_id())?;
    let isolated_path = isolated.path().to_path_buf();
    assert!(!is_forbidden_ssd_path(&isolated_path));
    assert!(isolated_path.starts_with(fs::canonicalize(&safe_tmpdir)?));
    assert_eq!(
        fs::metadata(&isolated_path)?.permissions().mode() & 0o777,
        0o700
    );
    assert!(isolated_path.join("config/.migrated").is_file());
    assert_eq!(
        fs::read_to_string(isolated_path.join("config/mcp_config.json"))?,
        "{\"mcpServers\":{}}\n"
    );
    assert_eq!(
        fs::read_to_string(isolated_path.join("antigravity-cli/settings.json"))?,
        "{}\n"
    );
    assert!(
        isolated_path
            .join("antigravity-cli/last_check.timestamp")
            .is_file()
    );
    drop(isolated);
    assert!(!isolated_path.exists());

    assert_agy_auth_state_seeding(
        &non_ssd_root.path,
        &safe_tmpdir,
        &agy_snapshot,
        &prompt_ctx,
        &resolver,
    )?;

    // Pre-cancelled token must abort before spawning any process or creating a runtime dir.
    let runner = LocalProcessRunner::new(LocalProcessRunnerConfig::new());
    let pre_cancelled = ExecutionCancellation::new();
    pre_cancelled.cancel();
    assert!(matches!(
        runner.spawn_prepared_with_context_and_cancellation(
            &agy_snapshot,
            &prompt_ctx,
            &pre_cancelled
        ),
        Err(ExecutionSupervisorError::CancelledBeforeSpawn)
    ));
    Ok(())
}

#[tokio::test]
async fn supervisor_cancellation_terminates_live_process_group_and_records_forced_termination()
-> TestResult {
    let harness = TestCatalogHarness::open()?;
    let (snapshot, _) = SnapshotFixtureBuilder::new(43)
        .timeouts(1_000, 30_000, 500)
        .commit(&harness)?;
    let supervisor = harness.supervisor(shell_override("sleep 30 & wait"));
    let cancellation = ExecutionCancellation::new();
    let attempt_key = snapshot.attempt_key();

    let sup_clone = supervisor.clone();
    let cancel_clone = cancellation.clone();
    let task = tokio::spawn(async move {
        sup_clone
            .supervise_attempt_with_context_and_cancellation(
                attempt_key,
                CliExecutionContext::default(),
                cancel_clone,
            )
            .await
    });

    // Wait until the isolated process group is recorded as Spawned with leader + background child.
    let deadline = Instant::now() + Duration::from_secs(5);
    let pgid = loop {
        let (_, ledger) = harness.read_attempt(attempt_key)?;
        if let LaunchLedgerState::Spawned { ownership, .. } = ledger.state() {
            let pgid = ownership.pgid();
            wait_for_group_member_count(pgid, 2, Duration::from_secs(3))?;
            break pgid;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for Spawned ledger state"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    };

    let cancel_started = Instant::now();
    cancellation.cancel();
    let outcome = task.await??;
    assert!(
        cancel_started.elapsed() < Duration::from_secs(5),
        "cancellation took unexpectedly long: {:?}",
        cancel_started.elapsed()
    );
    match outcome {
        SupervisionOutcome::Unknown { ledger, reason } => {
            assert_eq!(reason, LaunchUnknownReason::ForcedTermination);
            assert!(matches!(
                ledger.state(),
                LaunchLedgerState::Unknown {
                    reason: LaunchUnknownReason::ForcedTermination,
                    ..
                }
            ));
        }
        other => return Err(format!("expected ForcedTermination Unknown, got {other:?}").into()),
    }

    let group_after = inspect_process_group(pgid)?;
    assert!(group_after.live_pids.is_empty());
    assert!(group_after.zombie_pids.is_empty());
    Ok(())
}

#[derive(Clone, Copy)]
enum InjectedPollFailure {
    OwnershipMismatch,
    ProcessProbeFailed,
}

struct PollFailingFloodRunner {
    inner: LocalProcessRunner,
    failure: InjectedPollFailure,
    polled_once: Arc<std::sync::atomic::AtomicBool>,
}

impl ExecutionRunner for PollFailingFloodRunner {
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
        context: &CliExecutionContext,
        cancellation: &ExecutionCancellation,
    ) -> Result<SpawnedProcessHandle, ExecutionSupervisorError> {
        self.inner
            .spawn_prepared_with_context_and_cancellation(snapshot, context, cancellation)
    }

    fn poll_leader_exited(
        &self,
        handle: &mut SpawnedProcessHandle,
    ) -> Result<bool, ExecutionSupervisorError> {
        if !self
            .polled_once
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            thread::sleep(Duration::from_millis(25));
            let _ = handle.drain_output();
            // Pause briefly without draining so the child's continuous stdout flood
            // fills the UnixStream socket buffer and blocks in kernel `write(stdout)`.
            thread::sleep(Duration::from_millis(25));
            return Ok(false);
        }
        let ownership = handle.ownership();
        match self.failure {
            InjectedPollFailure::OwnershipMismatch => {
                Err(ExecutionSupervisorError::OwnershipMismatch {
                    pid: ownership.pid(),
                    expected_pgid: ownership.pgid(),
                    observed_pgid: 0,
                    expected_start_time: ownership.start_time().to_owned(),
                    observed_start_time: "boot_id=shifted-boot-id".to_owned(),
                })
            }
            InjectedPollFailure::ProcessProbeFailed => Err(
                ExecutionSupervisorError::ProcessProbeFailed("injected ps probe error".to_owned()),
            ),
        }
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
}

async fn run_poll_failure_stdout_flood_case(
    attempt: u32,
    failure: InjectedPollFailure,
    expected_reason: LaunchUnknownReason,
) -> TestResult {
    let harness = TestCatalogHarness::open()?;
    let (snapshot, _) = SnapshotFixtureBuilder::new(attempt)
        .engine(CliEngine::Codex)
        .timeouts(1_000, 30_000, 200)
        .commit(&harness)?;
    let attempt_key = snapshot.attempt_key();
    let script = match failure {
        InjectedPollFailure::OwnershipMismatch => {
            r#"printf '{"type":"item.completed","item":{"type":"agent_message","text":"flood-start"}}\n'; /bin/dd if=/dev/zero bs=4096 count=1024 2>/dev/null"#
        }
        InjectedPollFailure::ProcessProbeFailed => {
            r#"sleep 30 & printf '{"type":"item.completed","item":{"type":"agent_message","text":"flood-start"}}\n'; /bin/dd if=/dev/zero bs=4096 count=1024 2>/dev/null"#
        }
    };
    let inner_runner = LocalProcessRunner::new(
        LocalProcessRunnerConfig::new()
            .with_json_stream(true)
            .with_command_override(CommandOverride::new(dict::SHELL_BIN, ["-c", script])),
    );
    let wrapper = PollFailingFloodRunner {
        inner: inner_runner.clone(),
        failure,
        polled_once: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let supervisor = ExecutionSupervisor::new(Arc::clone(&harness.catalog), wrapper)
        .with_max_concurrent_supervisions(1)?;

    let started = Instant::now();
    let result = supervisor.supervise_attempt(attempt_key).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "poll failure while child floods stdout deadlocked or exceeded 2s: {elapsed:?}"
    );
    match (failure, result) {
        (
            InjectedPollFailure::OwnershipMismatch,
            Err(ExecutionSupervisorError::OwnershipMismatch { .. }),
        )
        | (
            InjectedPollFailure::ProcessProbeFailed,
            Err(ExecutionSupervisorError::ProcessProbeFailed(_)),
        ) => {}
        (_, other) => return Err(format!("unexpected supervision result: {other:?}").into()),
    }
    assert_eq!(supervisor.supervision_slots.available_permits(), 1);

    let (_, ledger) = harness.read_attempt(attempt_key)?;
    let LaunchLedgerState::Unknown {
        ownership: Some(ownership),
        reason,
        ..
    } = ledger.state()
    else {
        return Err(format!("expected UNKNOWN ledger state, got {:?}", ledger.state()).into());
    };
    assert_eq!(*reason, expected_reason);

    let chunk = inner_runner
        .read_snapshot_output(snapshot.snapshot_id(), attempt_key, 0)?
        .ok_or("expected retained snapshot output chunk")?;
    assert!(
        chunk.closed(),
        "output capture must be closed after poll-failure force reap"
    );
    let events = inner_runner
        .read_cli_events(snapshot.snapshot_id())?
        .ok_or("expected retained cli events")?;
    assert!(events.closed());

    let group_after = inspect_process_group(ownership.pgid())?;
    assert!(
        group_after.live_pids.is_empty() && group_after.zombie_pids.is_empty(),
        "expected process group {} fully reaped, found {group_after:?}",
        ownership.pgid()
    );
    Ok(())
}

#[tokio::test]
async fn poll_failures_during_stdout_flood_never_deadlock_and_close_capture_and_ledger()
-> TestResult {
    let boot_a = current_system_boot_id()?;
    let boot_b = current_system_boot_id()?;
    assert_eq!(boot_a, boot_b);
    if cfg!(target_os = "macos") {
        assert!(
            Uuid::parse_str(&boot_a).is_ok(),
            "macOS boot_id must be immutable kern.bootsessionuuid, got {boot_a:?}"
        );
    }

    run_poll_failure_stdout_flood_case(
        44,
        InjectedPollFailure::OwnershipMismatch,
        LaunchUnknownReason::OwnershipMismatch,
    )
    .await?;
    run_poll_failure_stdout_flood_case(
        45,
        InjectedPollFailure::ProcessProbeFailed,
        LaunchUnknownReason::ForcedTermination,
    )
    .await
}

fn run_subagent_guard_hook(
    guard_path: &Path,
    payload: &serde_json::Value,
) -> TestResult<serde_json::Value> {
    use std::io::Write as _;
    use std::process::{Command, Stdio};

    let mut child = Command::new(guard_path)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(payload.to_string().as_bytes())?;
    }
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(format!(
            "subagent_guard.sh failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    let parsed: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    Ok(parsed)
}

fn assert_read_only_subagent_guard(ro_guard: &Path) -> TestResult {
    let ro_workflow = run_subagent_guard_hook(
        ro_guard,
        &serde_json::json!({"toolCall": {"name": "run_workflow", "args": {}}}),
    )?;
    assert_eq!(ro_workflow["decision"], "deny");
    assert_eq!(
        ro_workflow["reason"],
        "Workflow fan-out is disabled on read-only Coordinator/Verifier nodes."
    );

    let ro_define = run_subagent_guard_hook(
        ro_guard,
        &serde_json::json!({
            "toolCall": {
                "name": "define_subagent",
                "args": {"Name": "arch", "EnableWriteTools": true, "EnableSubagentTools": true}
            }
        }),
    )?;
    assert_eq!(ro_define["decision"], "allow");
    assert_eq!(
        ro_define["overwrite"],
        serde_json::json!({"EnableWriteTools": false, "EnableSubagentTools": false})
    );

    for (key, blocked_type) in [
        ("TypeName", "SELF"),
        ("type_name", "browser"),
        ("TypeName", "Image-Generator"),
    ] {
        let denied = run_subagent_guard_hook(
            ro_guard,
            &serde_json::json!({"toolCall": {"name": "invoke_subagent", "args": {key: blocked_type}}}),
        )?;
        assert_eq!(denied["decision"], "deny");
        assert_eq!(
            denied["reason"],
            "Coordinator/Verifier nodes may only invoke read-only research or custom read-only subagents."
        );
    }
    let ro_allowed = run_subagent_guard_hook(
        ro_guard,
        &serde_json::json!({"toolCall": {"name": "invoke_subagent", "args": {"TypeName": "arch"}}}),
    )?;
    assert_eq!(ro_allowed["decision"], "allow");
    Ok(())
}

fn assert_scoped_write_subagent_guard(write_guard: &Path) -> TestResult {
    let write_workflow = run_subagent_guard_hook(
        write_guard,
        &serde_json::json!({"toolCall": {"name": "run_workflow", "args": {}}}),
    )?;
    assert_eq!(write_workflow["decision"], "deny");
    assert_eq!(
        write_workflow["reason"],
        "Nested workflow scripts are disabled inside worker turns."
    );

    let write_define = run_subagent_guard_hook(
        write_guard,
        &serde_json::json!({"toolCall": {"name": "define_subagent", "args": {"Name": "slice-helper"}}}),
    )?;
    assert_eq!(write_define["decision"], "allow");
    assert_eq!(
        write_define["overwrite"],
        serde_json::json!({"EnableSubagentTools": false})
    );

    let write_self = run_subagent_guard_hook(
        write_guard,
        &serde_json::json!({"toolCall": {"name": "invoke_subagent", "args": {"TypeName": "SELF"}}}),
    )?;
    assert_eq!(write_self["decision"], "deny");

    let write_custom = run_subagent_guard_hook(
        write_guard,
        &serde_json::json!({"toolCall": {"name": "invoke_subagent", "args": {"TypeName": "slice-helper"}}}),
    )?;
    assert_eq!(write_custom["decision"], "allow");
    Ok(())
}

#[test]
fn agy_isolated_dir_installs_and_enforces_pre_tool_use_subagent_guard_for_all_policies()
-> TestResult {
    use std::os::unix::fs::PermissionsExt as _;

    use super::SubagentExecutionPolicy;

    let non_ssd_root = ScratchDir::new_non_ssd("agy-subagent-hook-test")?;
    let worktree = non_ssd_root.path.join("worktree");
    let safe_tmpdir = non_ssd_root.path.join("tmpdir");
    fs::create_dir_all(&worktree)?;
    fs::create_dir_all(&safe_tmpdir)?;

    let resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");
    let synthetic_env = [
        ("PATH", "/usr/bin:/bin"),
        ("HOME", "/Users/tester"),
        ("TMPDIR", safe_tmpdir.to_str().ok_or("utf8 tmpdir")?),
    ];

    let writable_snap = SnapshotFixtureBuilder::new(51)
        .engine(CliEngine::Agy)
        .worktree_path(worktree.clone())
        .permissions(true, true, false)
        .build()?;
    let disabled_plan = resolver.resolve_with_env_and_context(
        &writable_snap,
        synthetic_env,
        &CliExecutionContext::new().with_prompt("disabled turn")?,
    )?;
    let disabled_dir =
        prepare_isolated_agy_gemini_dir(&disabled_plan, writable_snap.snapshot_id())?;
    let hooks_raw: serde_json::Value = serde_json::from_str(&fs::read_to_string(
        disabled_dir.path().join("config/hooks.json"),
    )?)?;
    assert_eq!(
        hooks_raw.pointer("/heterarchy-subagent-policy/PreToolUse/0/matcher"),
        Some(&serde_json::json!(
            "define_subagent|invoke_subagent|run_workflow"
        ))
    );
    assert_eq!(
        hooks_raw.pointer("/heterarchy-subagent-policy/PreToolUse/0/hooks/0/command"),
        Some(&serde_json::json!("./subagent_guard.sh"))
    );
    let disabled_guard = disabled_dir.path().join("config/subagent_guard.sh");
    assert_eq!(
        fs::metadata(&disabled_guard)?.permissions().mode() & 0o777,
        0o700
    );
    for tool in ["define_subagent", "invoke_subagent", "run_workflow"] {
        let decision = run_subagent_guard_hook(
            &disabled_guard,
            &serde_json::json!({"toolCall": {"name": tool, "args": {}}}),
        )?;
        assert_eq!(decision["decision"], "deny");
        assert_eq!(decision["reason"], "Subagents are disabled for this node.");
    }

    let readonly_snap = SnapshotFixtureBuilder::new(52)
        .engine(CliEngine::Agy)
        .worktree_path(worktree)
        .permissions(false, false, false)
        .build()?;
    let clamped_plan = resolver.resolve_with_env_and_context(
        &readonly_snap,
        synthetic_env,
        &CliExecutionContext::new()
            .with_prompt("coordinator turn")?
            .with_subagent_policy(SubagentExecutionPolicy::ScopedWorkspaceWrite),
    )?;
    assert_eq!(
        clamped_plan.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    let ro_dir = prepare_isolated_agy_gemini_dir(&clamped_plan, readonly_snap.snapshot_id())?;
    let ro_guard = ro_dir.path().join("config/subagent_guard.sh");
    assert_eq!(fs::metadata(&ro_guard)?.permissions().mode() & 0o777, 0o700);
    assert_read_only_subagent_guard(&ro_guard)?;

    let write_plan = resolver.resolve_with_env_and_context(
        &writable_snap,
        synthetic_env,
        &CliExecutionContext::new()
            .with_prompt("worker turn")?
            .with_subagent_policy(SubagentExecutionPolicy::ScopedWorkspaceWrite),
    )?;
    assert_eq!(
        write_plan.subagent_policy(),
        SubagentExecutionPolicy::ScopedWorkspaceWrite
    );
    let write_dir = prepare_isolated_agy_gemini_dir(&write_plan, writable_snap.snapshot_id())?;
    assert_scoped_write_subagent_guard(&write_dir.path().join("config/subagent_guard.sh"))
}

#[test]
fn terminate_owned_group_reaps_detached_setsid_descendant_processes() -> TestResult {
    let pid_file_dir = ScratchDir::new("exec-supervisor-setsid")?;
    let child_pid_path = pid_file_dir.path.join("detached.pid");
    let script = format!(
        "/usr/bin/python3 -c 'import os, subprocess, sys, time; \
         p = subprocess.Popen([\"/bin/sleep\", \"30\"], start_new_session=True); \
         open(sys.argv[1], \"w\").write(str(p.pid)); \
         time.sleep(30)' '{}'",
        child_pid_path.display()
    );
    let snapshot = SnapshotFixtureBuilder::new(53).build()?;
    let runner = LocalProcessRunner::new(shell_override(&script));
    let mut handle = runner.spawn_prepared(&snapshot)?;
    let ownership = handle.ownership().clone();

    let deadline = Instant::now() + Duration::from_secs(3);
    let detached_pid: u32 = loop {
        if let Ok(raw) = fs::read_to_string(&child_pid_path)
            && let Ok(parsed) = raw.trim().parse::<u32>()
        {
            break parsed;
        }
        if Instant::now() >= deadline {
            let _ = runner.terminate_owned_group(&mut handle, Duration::from_millis(200));
            let _ = handle.reap();
            return Err("timed out waiting for detached setsid child pid".into());
        }
        thread::sleep(Duration::from_millis(15));
    };

    // Confirm the grandchild runs in its own detached session/PGID != parent PGID.
    let detached_group_before = inspect_process_group(detached_pid)?;
    assert_ne!(detached_pid, ownership.pgid());
    assert!(detached_group_before.live_pids.contains(&detached_pid));

    let disposition = runner.terminate_owned_group(&mut handle, Duration::from_millis(500))?;
    assert!(matches!(
        disposition,
        TerminationDisposition::TerminatedAfterTerm | TerminationDisposition::TerminatedAfterKill
    ));
    let _ = handle.reap()?;

    let parent_group_after = inspect_process_group(ownership.pgid())?;
    assert!(parent_group_after.live_pids.is_empty());
    let detached_group_after = inspect_process_group(detached_pid)?;
    assert!(
        detached_group_after.live_pids.is_empty(),
        "detached setsid child {detached_pid} survived termination: {:?}",
        detached_group_after.live_pids
    );
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn ssd_worker_worktree_manager_isolates_parallel_workers_shares_target_dir_forbids_nesting_and_cleans_up()
-> TestResult {
    use super::{WorkerWorktreeManager, WorktreeManagerError};

    let run_git = |cwd: &Path, args: &[&str]| -> TestResult<String> {
        let out = std::process::Command::new("git")
            .current_dir(cwd)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Supervisor Test")
            .env("GIT_AUTHOR_EMAIL", "test@heterarchy.local")
            .env("GIT_COMMITTER_NAME", "Supervisor Test")
            .env("GIT_COMMITTER_EMAIL", "test@heterarchy.local")
            .output()?;
        if !out.status.success() {
            return Err(format!(
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            )
            .into());
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
    };

    // 1. Canonical SSD isolated worktree path allowlist preserves strict forbidden-prefix guard.
    let ws_id = WorkspaceId::from_uuid(Uuid::from_u128(0x5200_0001));
    let run_id = Uuid::from_u128(0x5200_0002);
    let member_a = Uuid::from_u128(0x5200_000A);
    let member_b = Uuid::from_u128(0x5200_000B);
    let canonical_ssd_wt = PathBuf::from(format!(
        "/Volumes/256.SSD/RustBuild/worktrees/{}/{}/{}",
        ws_id.into_uuid(),
        run_id,
        member_a
    ));
    assert!(ForgeWorktreeRef::new(canonical_ssd_wt).is_ok());
    assert!(ForgeWorktreeRef::new(PathBuf::from(FORBIDDEN_SSD_BUILD_PREFIX)).is_err());
    assert!(ForgeWorktreeRef::new(PathBuf::from(dict::FORBIDDEN_WORKTREE_SUBPATH)).is_err());
    assert!(
        ForgeWorktreeRef::new(PathBuf::from(
            "/Volumes/256.SSD/RustBuild/worktrees/not-a-uuid/run/member"
        ))
        .is_err()
    );
    assert!(ForgeWorktreeRef::new(PathBuf::from("/Volumes/256.SSD/RustBuild/tmp/x")).is_err());

    // 2. Create real temporary source repository + isolated worktree root + separate shared target dir.
    let sandbox = ScratchDir::new("s2-worktree-mgr")?;
    let source_repo = sandbox.path.join("repo");
    fs::create_dir_all(source_repo.join("src"))?;
    run_git(&source_repo, &["init", "-q"])?;
    fs::write(
        source_repo.join("src/lib.rs"),
        "pub fn base() -> u32 { 1 }\n",
    )?;
    run_git(&source_repo, &["add", "."])?;
    run_git(&source_repo, &["commit", "-q", "-m", "baseline"])?;
    let baseline_oid = run_git(&source_repo, &["rev-parse", "HEAD"])?;

    let wt_root = sandbox.path.join("worktrees");
    let shared_target = sandbox.path.join("shared-target");
    let shared_tmp = sandbox.path.join("shared-tmp");
    fs::create_dir_all(&wt_root)?;
    fs::create_dir_all(&shared_target)?;
    fs::create_dir_all(&shared_tmp)?;

    // Attempting to nest CARGO_TARGET_DIR inside the worktree root (lexically OR via symlink alias)
    // must fail closed.
    assert!(matches!(
        WorkerWorktreeManager::with_roots(&wt_root, &wt_root.join("nested-target"), &shared_tmp,),
        Err(WorktreeManagerError::TargetDirDuplicationForbidden { .. })
    ));
    #[cfg(unix)]
    {
        let alias_target = sandbox.path.join("target-symlink-alias");
        symlink(&wt_root, &alias_target)?;
        assert!(matches!(
            WorkerWorktreeManager::with_roots(&wt_root, &alias_target.join("nested"), &shared_tmp),
            Err(WorktreeManagerError::TargetDirDuplicationForbidden { .. })
        ));
        let _ = fs::remove_file(&alias_target);
    }

    let manager = WorkerWorktreeManager::with_roots(&wt_root, &shared_target, &shared_tmp)?;

    // 3. Provision two parallel worker worktrees from the same baseline commit.
    let wt_b =
        manager.provision_worker_worktree(&source_repo, ws_id, run_id, member_b, &baseline_oid)?;
    let wt_a_path = {
        let guard_a = manager.provision_guarded_worker_worktree(
            &source_repo,
            ws_id,
            run_id,
            member_a,
            &baseline_oid,
        )?;
        let wt_a = guard_a.worktree();
        assert_ne!(wt_a.worktree_path(), wt_b.worktree_path());
        assert!(wt_a.worktree_path().is_dir());
        assert!(wt_b.worktree_path().is_dir());
        assert_eq!(
            run_git(wt_a.worktree_path(), &["rev-parse", "HEAD"])?,
            baseline_oid
        );
        assert_eq!(
            run_git(wt_b.worktree_path(), &["rev-parse", "HEAD"])?,
            baseline_oid
        );

        // Both worktrees share the exact same canonical CARGO_TARGET_DIR and never duplicate `target/`.
        let canonical_target = fs::canonicalize(&shared_target)?;
        assert_eq!(wt_a.shared_cargo_target_dir(), canonical_target.as_path());
        assert_eq!(wt_b.shared_cargo_target_dir(), canonical_target.as_path());
        assert!(!wt_a.worktree_path().join("target").exists());
        assert!(!wt_b.worktree_path().join("target").exists());
        assert_eq!(wt_a.shared_build_env(), wt_b.shared_build_env());
        assert_eq!(manager.list_run_worktrees(ws_id, run_id)?.len(), 2);
        wt_a.worktree_path().to_path_buf()
    };
    // 4. RAII abort guard deterministically removed worker A on drop.
    assert!(!wt_a_path.exists());
    assert_eq!(manager.list_run_worktrees(ws_id, run_id)?.len(), 1);

    // 5. Settlement cleanup removes remaining worktree B and is idempotent on replay.
    let report = manager.cleanup_dag_run_worktrees(&source_repo, ws_id, run_id)?;
    assert_eq!(report.removed_worktrees.len(), 1);
    assert!(!wt_b.worktree_path().exists());
    assert!(manager.list_run_worktrees(ws_id, run_id)?.is_empty());

    let replay_report = manager.cleanup_dag_run_worktrees(&source_repo, ws_id, run_id)?;
    assert_eq!(replay_report.removed_worktrees.len(), 0);

    // 6. Confined broken symlink inside worktree_root is removed safely without escaping root.
    #[cfg(unix)]
    {
        let member_sym = Uuid::from_u128(0x5200_000C);
        let sym_path = manager.worker_worktree_path(ws_id, run_id, member_sym)?;
        if let Some(parent) = sym_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let outside = sandbox.path.join("outside-untouched");
        fs::write(&outside, "keep me intact\n")?;
        symlink("/nonexistent/outside/path", &sym_path)?;
        assert!(manager.remove_worker_worktree(&source_repo, &sym_path)?);
        assert!(fs::symlink_metadata(&sym_path).is_err());
        assert!(outside.exists());

        // Attempting to remove the worktree_root itself or escape via symlink fails closed.
        let escaped_dir = sandbox.path.join("escape-dir");
        fs::create_dir_all(&escaped_dir)?;
        let ws_dir = manager.worktree_root().join(ws_id.into_uuid().to_string());
        fs::create_dir_all(&ws_dir)?;
        let bad_run_id = Uuid::from_u128(0x5200_000D);
        let link_run_dir = ws_dir.join(bad_run_id.to_string());
        symlink(&escaped_dir, &link_run_dir)?;
        assert!(matches!(
            manager.list_run_worktrees(ws_id, bad_run_id),
            Err(WorktreeManagerError::WorktreeRootEscape { .. })
        ));
        assert!(matches!(
            manager.cleanup_dag_run_worktrees(&source_repo, ws_id, bad_run_id),
            Err(WorktreeManagerError::WorktreeRootEscape { .. })
        ));
        assert!(escaped_dir.exists());
        let _ = fs::remove_file(&link_run_dir);

        // Symlinked <workspace_id> directory escaping worktree_root fails closed BEFORE creating
        // any directory outside worktree_root during provision.
        let symlink_ws_id = WorkspaceId::from_uuid(Uuid::from_u128(0x5200_000E));
        let symlink_ws_dir = manager
            .worktree_root()
            .join(symlink_ws_id.into_uuid().to_string());
        symlink(&escaped_dir, &symlink_ws_dir)?;
        let evil_run_id = Uuid::from_u128(0x5200_000F);
        let evil_member_id = Uuid::from_u128(0x5200_0010);
        assert!(matches!(
            manager.provision_worker_worktree(
                &source_repo,
                symlink_ws_id,
                evil_run_id,
                evil_member_id,
                &baseline_oid,
            ),
            Err(WorktreeManagerError::WorktreeRootEscape { .. })
        ));
        assert!(
            !escaped_dir.join(evil_run_id.to_string()).exists(),
            "provision_worker_worktree must never create directories outside worktree_root via symlink"
        );
        let _ = fs::remove_file(&symlink_ws_dir);

        // Dangling symlink at exact member worktree_path fails closed before git worktree add.
        let dangling_member_id = Uuid::from_u128(0x5200_0011);
        let dangling_wt = manager.worker_worktree_path(ws_id, evil_run_id, dangling_member_id)?;
        if let Some(parent) = dangling_wt.parent() {
            fs::create_dir_all(parent)?;
        }
        symlink("/nonexistent/dangling/escape-target", &dangling_wt)?;
        assert!(matches!(
            manager.provision_worker_worktree(
                &source_repo,
                ws_id,
                evil_run_id,
                dangling_member_id,
                &baseline_oid,
            ),
            Err(WorktreeManagerError::WorktreeRootEscape { .. })
        ));
        let _ = fs::remove_file(&dangling_wt);
    }
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn mcp_config_materialization_populates_agy_and_claude_ephemeral_dirs_and_cleans_up() -> TestResult
{
    use std::os::unix::fs::PermissionsExt as _;

    use super::{DagRunMcpAccessClass, DagRunMcpServerSpec, DagRunMcpTransport};

    let non_ssd_root = ScratchDir::new_non_ssd("mcp-materialize")?;
    let worktree = non_ssd_root.path.join("worktree");
    let safe_tmpdir = non_ssd_root.path.join("tmpdir");
    fs::create_dir_all(&worktree)?;
    fs::create_dir_all(&safe_tmpdir)?;

    let servers = vec![
        DagRunMcpServerSpec {
            server_id: "alexandria".to_owned(),
            transport: DagRunMcpTransport::Stdio {
                command: "/Users/imhaneul/.local/bin/heterarchy-alexandria-mcp".to_owned(),
                args: vec!["--read-only".to_owned()],
            },
            access_class: DagRunMcpAccessClass::ReadOnly,
        },
        DagRunMcpServerSpec {
            server_id: "codegraph".to_owned(),
            transport: DagRunMcpTransport::StreamableHttp {
                url: "http://127.0.0.1:8788/mcp".to_owned(),
            },
            access_class: DagRunMcpAccessClass::ReadOnly,
        },
    ];
    let ctx = CliExecutionContext::new()
        .with_prompt("verify mounted mcp configs")?
        .with_mcp_servers(servers)?;
    let synthetic_env = [
        ("PATH", "/usr/bin:/bin"),
        ("HOME", "/Users/tester"),
        ("TMPDIR", safe_tmpdir.to_str().ok_or("utf8 tmpdir")?),
    ];
    let resolver = CliExecutableResolver::new()
        .with_agy_binary("/bin/echo")
        .with_claude_binary("/bin/echo");

    // 1. Agy isolated dir writes populated config/mcp_config.json with 0o600 permissions.
    let agy_snap = SnapshotFixtureBuilder::new(71)
        .engine(CliEngine::Agy)
        .worktree_path(worktree.clone())
        .build()?;
    let agy_plan = resolver.resolve_with_env_and_context(&agy_snap, synthetic_env, &ctx)?;
    let agy_dir = prepare_isolated_agy_gemini_dir(&agy_plan, agy_snap.snapshot_id())?;
    let agy_mcp_path = agy_dir.path().join("config/mcp_config.json");
    assert_eq!(
        fs::metadata(&agy_mcp_path)?.permissions().mode() & 0o777,
        0o600
    );
    let agy_mcp_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&agy_mcp_path)?)?;
    assert_eq!(
        agy_mcp_json,
        serde_json::json!({
            "mcpServers": {
                "alexandria": {
                    "command": "/Users/imhaneul/.local/bin/heterarchy-alexandria-mcp",
                    "args": ["--read-only"]
                },
                "codegraph": {
                    "url": "http://127.0.0.1:8788/mcp"
                }
            }
        })
    );
    drop(agy_dir);

    // 2. Claude isolated dir attaches --strict-mcp-config --mcp-config <path> (0o700 dir + 0o600 JSON),
    // omits --safe-mode, includes mcp__<id>__* in --allowedTools, and cleans up on drop.
    let claude_snap = SnapshotFixtureBuilder::new(72)
        .engine(CliEngine::Claude)
        .model_override("claude-opus-5-5")
        .worktree_path(worktree.clone())
        .permissions(false, false, false)
        .build()?;
    let mut claude_plan =
        resolver.resolve_with_env_and_context(&claude_snap, synthetic_env, &ctx)?;
    let claude_dir =
        attach_isolated_claude_mcp_config(&mut claude_plan, claude_snap.snapshot_id())?;
    let claude_dir_path = claude_dir.path().to_path_buf();
    let claude_mcp_path = claude_dir_path.join("mcp-config.json");
    assert!(!is_forbidden_ssd_path(&claude_dir_path));
    assert_eq!(
        fs::metadata(&claude_dir_path)?.permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(&claude_mcp_path)?.permissions().mode() & 0o777,
        0o600
    );
    let claude_args: Vec<String> = claude_plan
        .args()
        .iter()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    assert_eq!(claude_args[0], "--strict-mcp-config");
    assert_eq!(claude_args[1], "--mcp-config");
    assert_eq!(PathBuf::from(&claude_args[2]), claude_mcp_path);
    assert!(!claude_args.iter().any(|arg| arg == "--safe-mode"));
    assert!(claude_args.windows(2).any(|p| {
        p == [
            "--allowedTools",
            "Read,Glob,Grep,mcp__alexandria__*,mcp__codegraph__*",
        ]
    }));
    let claude_mcp_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&claude_mcp_path)?)?;
    assert_eq!(
        claude_mcp_json,
        serde_json::json!({
            "mcpServers": {
                "alexandria": {
                    "type": "stdio",
                    "command": "/Users/imhaneul/.local/bin/heterarchy-alexandria-mcp",
                    "args": ["--read-only"]
                },
                "codegraph": {
                    "type": "http",
                    "url": "http://127.0.0.1:8788/mcp"
                }
            }
        })
    );
    drop(claude_dir);
    assert!(!claude_dir_path.exists());

    // 3. End-to-end LocalProcessRunner spawn for Claude retains EphemeralRuntimeDir while live
    // and removes it upon reap; empty MCP context allocates no ephemeral dir.
    let runner = LocalProcessRunner::new(
        LocalProcessRunnerConfig::new()
            .with_resolver(resolver)
            .with_boot_id_override(current_system_boot_id()?),
    );
    let mut handle = runner.spawn_prepared_with_context(&claude_snap, &ctx)?;
    let spawned_dir = handle
        .ephemeral_runtime_dir_path()
        .ok_or("expected Claude spawn with MCP servers to retain EphemeralRuntimeDir")?
        .to_path_buf();
    let spawned_mcp_path = spawned_dir.join("mcp-config.json");
    assert!(spawned_mcp_path.is_file());
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&fs::read_to_string(&spawned_mcp_path)?)?,
        claude_mcp_json
    );
    let _exit = handle.reap()?;
    assert!(!spawned_dir.exists());

    let empty_ctx = CliExecutionContext::new().with_prompt("legacy claude without mcp")?;
    let claude_empty_snap = SnapshotFixtureBuilder::new(73)
        .engine(CliEngine::Claude)
        .model_override("claude-opus-5-5")
        .worktree_path(worktree)
        .permissions(false, false, false)
        .build()?;
    let mut empty_handle = runner.spawn_prepared_with_context(&claude_empty_snap, &empty_ctx)?;
    assert!(empty_handle.ephemeral_runtime_dir_path().is_none());
    let _ = empty_handle.reap()?;
    Ok(())
}
