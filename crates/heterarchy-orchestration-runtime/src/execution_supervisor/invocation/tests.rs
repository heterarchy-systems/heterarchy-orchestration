use std::error::Error;
use std::ffi::OsString;
use std::fs;
use std::os::unix::ffi::OsStringExt as _;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use forge_domain::{
    ActivityId, AgentAssignmentId, DagNodeId, DagRevisionNumber, DirectTokenId, GoalId, WorkspaceId,
};
use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
    ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LeaseRef, McpGrant,
};
use heterarchy_orchestration_sessions::{
    AgentProfileId, AgentProfileRevision, CliEngine, ExecutionPreference, RolePromptDigest,
};
use uuid::Uuid;

use super::path_guard::MAX_BEARER_FILE_BYTES;
use super::{
    CliExecutableResolver, CliExecutionContext, ExecutionSupervisorError,
    FORBIDDEN_SSD_BUILD_PREFIX, SubagentExecutionPolicy,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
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

fn sample_snapshot(workspace_id: WorkspaceId) -> TestResult<AssignmentExecutionSnapshot> {
    let attempt_key = ExecutionAttemptKey::new(
        workspace_id,
        GoalId::from_uuid(Uuid::from_u128(0xAA01)),
        DagRevisionNumber::new(1)?,
        DagNodeId::from_uuid(Uuid::from_u128(0xAA02)),
        AgentAssignmentId::from_uuid(Uuid::from_u128(0xAA03)),
        1,
    )?;
    let profile_revision = AgentProfileRevision::new(1)?;
    let digest = RolePromptDigest::new([0x33; 32])?;
    let preference = ExecutionPreference::new(
        CliEngine::Codex,
        "gpt-6-luna".to_owned(),
        Some("high".to_owned()),
        vec!["rust".to_owned()],
        Some(digest),
    )?;
    let parts = AssignmentExecutionSnapshotParts {
        snapshot_id: Uuid::from_u128(0xAA04),
        attempt_key,
        activity_id: ActivityId::from_uuid(Uuid::from_u128(0xAA05)),
        profile_id: AgentProfileId::from_uuid(Uuid::from_u128(0xAA06))?,
        profile_revision,
        resolved_engine: CliEngine::Codex,
        resolved_model: "gpt-6-luna".to_owned(),
        resolved_reasoning: Some("high".to_owned()),
        role_prompt_digest: Some(digest),
        worktree: ForgeWorktreeRef::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?,
        lease: LeaseRef::new(Uuid::from_u128(0xAA07), 1, 1_700_000_060_000)?,
        mcp_grant: Some(McpGrant::new(
            DirectTokenId::from_uuid(Uuid::from_u128(0xAA08)),
            1_700_000_000_000,
            1_700_000_060_000,
        )?),
        permissions: ExecutionPermissions::new(true, true, false),
        timeouts: ExecutionTimeouts::new(1_000, 5_000, 300)?,
        committed_at_ms: 1_700_000_001_000,
    };
    Ok(AssignmentExecutionSnapshot::resolve_from_profile(
        parts,
        Some(&preference),
        profile_revision,
    )?)
}

#[test]
fn bearer_file_and_workspace_id_inject_into_scrubbed_environment_without_reading_secret()
-> TestResult {
    let scratch = ScratchDir::new_non_ssd("inv-bearer-valid")?;
    let token_path = scratch.path.join("worker.bearer");
    let secret_sentinel = "tok-must-never-be-read-or-logged";
    fs::write(&token_path, secret_sentinel)?;

    let max_len_path = scratch.path.join("max-4096.bearer");
    let max_bytes = usize::try_from(MAX_BEARER_FILE_BYTES)?;
    fs::write(&max_len_path, vec![b'x'; max_bytes])?;

    let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xBB01));
    let run_id = Uuid::from_u128(0xBB02);
    let member_id = Uuid::from_u128(0xBB03);
    let backend_addr = "127.0.0.1:8798".parse()?;

    let context = CliExecutionContext::new()
        .with_workspace_id(workspace_id)?
        .with_dag_run_id(run_id)?
        .with_dag_member_id(member_id)?
        .with_orchestration_backend_addr(backend_addr)?
        .with_bearer_file(token_path.clone())?;
    assert_eq!(context.bearer_file(), Some(token_path.as_path()));

    let debug_str = format!("{context:?}");
    assert!(debug_str.contains("[REDACTED_PATH]"));
    assert!(!debug_str.contains(&token_path.display().to_string()));
    assert!(!debug_str.contains(secret_sentinel));

    let snapshot = sample_snapshot(workspace_id)?;
    let resolver = CliExecutableResolver::new().with_codex_binary("/usr/local/bin/codex");
    let plan = resolver.resolve_with_env_and_context(
        &snapshot,
        [
            ("PATH", "/usr/bin:/bin"),
            ("HETERARCHY_WORKSPACE_ID", "spoofed-workspace"),
            ("HETERARCHY_ORCHESTRATION_BEARER_FILE", "/spoofed/bearer"),
        ],
        &context,
    )?;

    assert_eq!(
        plan.env().get("HETERARCHY_WORKSPACE_ID"),
        Some(&OsString::from(workspace_id.to_string()))
    );
    assert_eq!(
        plan.env().get("HETERARCHY_DAG_RUN_ID"),
        Some(&OsString::from(run_id.to_string()))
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
        Some(&token_path.as_os_str().to_os_string())
    );

    // Exact 4096-byte boundary is accepted; ambient HETERARCHY_ORCHESTRATION_BEARER_FILE
    // is scrubbed when context.bearer_file() is None.
    let max_ctx = CliExecutionContext::new().with_bearer_file(max_len_path)?;
    assert!(max_ctx.bearer_file().is_some());
    let no_bearer_plan = resolver.resolve_with_env_and_context(
        &snapshot,
        [
            ("PATH", "/usr/bin:/bin"),
            ("HETERARCHY_ORCHESTRATION_BEARER_FILE", "/spoofed/bearer"),
        ],
        &CliExecutionContext::default(),
    )?;
    assert!(
        !no_bearer_plan
            .env()
            .contains_key("HETERARCHY_ORCHESTRATION_BEARER_FILE")
    );
    Ok(())
}

#[test]
fn with_bearer_file_rejects_empty_relative_missing_symlink_oversized_and_ssd_paths() -> TestResult {
    let scratch = ScratchDir::new_non_ssd("inv-bearer-reject")?;
    let real_file = scratch.path.join("real.bearer");
    fs::write(&real_file, "token-ok")?;

    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(PathBuf::new()),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(PathBuf::from("relative/token")),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    let nul_path = PathBuf::from(OsString::from_vec(b"/var/tmp/bad\0token".to_vec()));
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(nul_path),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(scratch.path.join("missing.bearer")),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(scratch.path.clone()),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));

    let symlink_path = scratch.path.join("link.bearer");
    symlink(&real_file, &symlink_path)?;
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(symlink_path),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));

    let empty_file = scratch.path.join("empty.bearer");
    fs::write(&empty_file, b"")?;
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(empty_file),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));

    let oversized_file = scratch.path.join("oversized.bearer");
    let over_bytes = usize::try_from(MAX_BEARER_FILE_BYTES + 1)?;
    fs::write(&oversized_file, vec![b'a'; over_bytes])?;
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(oversized_file),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));

    for ssd_path in [
        PathBuf::from(format!("{FORBIDDEN_SSD_BUILD_PREFIX}/bearer")),
        PathBuf::from("/volumes/256.ssd/rustbuild/case-variant/bearer"),
        PathBuf::from("/var/tmp/../../Volumes/256.SSD/RustBuild/traversal/bearer"),
    ] {
        assert!(matches!(
            CliExecutionContext::new().with_bearer_file(ssd_path),
            Err(ExecutionSupervisorError::InvalidExecutionContext(_))
        ));
    }

    // Ancestor links into the forbidden root are rejected even when it is absent.
    let ssd_root_link = scratch.path.join("ssd-root-link");
    symlink(FORBIDDEN_SSD_BUILD_PREFIX, &ssd_root_link)?;
    assert!(matches!(
        CliExecutionContext::new().with_bearer_file(ssd_root_link.join("real.bearer")),
        Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file cannot reside under /Volumes/256.SSD/RustBuild"
        ))
    ));

    // Real SSD files require the mount, independently of the runner's TMPDIR.
    if Path::new(FORBIDDEN_SSD_BUILD_PREFIX).is_dir() {
        let path = Path::new(FORBIDDEN_SSD_BUILD_PREFIX)
            .join(format!("inv-bearer-ssd-{}", Uuid::now_v7()));
        fs::create_dir(&path)?;
        let ssd_dir = ScratchDir { path };
        let ssd_real_file = ssd_dir.path.join("real.bearer");
        fs::write(&ssd_real_file, "token-on-ssd")?;
        assert!(matches!(
            CliExecutionContext::new().with_bearer_file(ssd_real_file),
            Err(ExecutionSupervisorError::InvalidExecutionContext(_))
        ));

        let ssd_dir_link = scratch.path.join("ssd-dir-link");
        symlink(&ssd_dir.path, &ssd_dir_link)?;
        assert!(matches!(
            CliExecutionContext::new().with_bearer_file(ssd_dir_link.join("real.bearer")),
            Err(ExecutionSupervisorError::InvalidExecutionContext(_))
        ));
    }

    // Re-validation before spawn catches post-builder replacement with a symlink.
    let mut_file = scratch.path.join("mutating.bearer");
    fs::write(&mut_file, "initial-token")?;
    let ctx = CliExecutionContext::new().with_bearer_file(mut_file.clone())?;
    fs::remove_file(&mut_file)?;
    symlink(&real_file, &mut_file)?;
    let snapshot = sample_snapshot(WorkspaceId::from_uuid(Uuid::from_u128(0xBB09)))?;
    let resolver = CliExecutableResolver::new().with_codex_binary("/usr/local/bin/codex");
    assert!(matches!(
        resolver.resolve_with_env_and_context(&snapshot, [("PATH", "/usr/bin:/bin")], &ctx),
        Err(ExecutionSupervisorError::InvalidExecutionContext(_))
    ));
    Ok(())
}

fn sample_snapshot_with_engine_and_write(
    workspace_id: WorkspaceId,
    engine: CliEngine,
    allow_workspace_write: bool,
) -> TestResult<AssignmentExecutionSnapshot> {
    let attempt_key = ExecutionAttemptKey::new(
        workspace_id,
        GoalId::from_uuid(Uuid::from_u128(0xAC01)),
        DagRevisionNumber::new(1)?,
        DagNodeId::from_uuid(Uuid::from_u128(0xAC02)),
        AgentAssignmentId::from_uuid(Uuid::from_u128(0xAC03)),
        1,
    )?;
    let profile_revision = AgentProfileRevision::new(1)?;
    let digest = RolePromptDigest::new([0x44; 32])?;
    let model = match engine {
        CliEngine::Codex => "gpt-6-luna",
        CliEngine::Agy => "gemini-4-hydrogen",
        CliEngine::Claude => "claude-sonnet-5-5",
    };
    let preference = ExecutionPreference::new(
        engine,
        model.to_owned(),
        Some("high".to_owned()),
        vec!["rust".to_owned()],
        Some(digest),
    )?;
    let parts = AssignmentExecutionSnapshotParts {
        snapshot_id: Uuid::from_u128(0xAC04),
        attempt_key,
        activity_id: ActivityId::from_uuid(Uuid::from_u128(0xAC05)),
        profile_id: AgentProfileId::from_uuid(Uuid::from_u128(0xAC06))?,
        profile_revision,
        resolved_engine: engine,
        resolved_model: model.to_owned(),
        resolved_reasoning: Some("high".to_owned()),
        role_prompt_digest: Some(digest),
        worktree: ForgeWorktreeRef::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?,
        lease: LeaseRef::new(Uuid::from_u128(0xAC07), 1, 1_700_000_060_000)?,
        mcp_grant: None,
        permissions: ExecutionPermissions::new(allow_workspace_write, true, false),
        timeouts: ExecutionTimeouts::new(1_000, 5_000, 300)?,
        committed_at_ms: 1_700_000_001_000,
    };
    Ok(AssignmentExecutionSnapshot::resolve_from_profile(
        parts,
        Some(&preference),
        profile_revision,
    )?)
}

#[test]
fn subagent_policy_gates_codex_agents_enabled_and_clamps_readonly_snapshots() -> TestResult {
    let ws = WorkspaceId::from_uuid(Uuid::from_u128(0xAC10));
    let resolver = CliExecutableResolver::new()
        .with_codex_binary("/usr/local/bin/codex")
        .with_agy_binary("/usr/local/bin/agy");
    let env = [("PATH", "/usr/bin:/bin")];

    let codex_writable = sample_snapshot_with_engine_and_write(ws, CliEngine::Codex, true)?;
    let codex_readonly = sample_snapshot_with_engine_and_write(ws, CliEngine::Codex, false)?;

    // Default context disables subagents.
    let disabled_plan = resolver.resolve_with_env_and_context(
        &codex_writable,
        env,
        &CliExecutionContext::new().with_prompt("implement slice")?,
    )?;
    assert_eq!(
        disabled_plan.subagent_policy(),
        SubagentExecutionPolicy::Disabled
    );
    assert!(
        disabled_plan
            .args()
            .contains(&OsString::from("agents.enabled=false"))
    );
    assert!(
        !disabled_plan
            .args()
            .contains(&OsString::from("agents.enabled=true"))
    );

    // ReadOnlyResearch enables Codex agents while keeping `-s read-only`.
    let ro_ctx = CliExecutionContext::new()
        .with_prompt("audit invariants")?
        .with_subagent_policy(SubagentExecutionPolicy::ReadOnlyResearch);
    let ro_plan = resolver.resolve_with_env_and_context(&codex_readonly, env, &ro_ctx)?;
    assert_eq!(
        ro_plan.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    assert!(
        ro_plan
            .args()
            .contains(&OsString::from("agents.enabled=true"))
    );
    assert!(ro_plan.args().contains(&OsString::from("read-only")));

    // ScopedWorkspaceWrite stays writable when snapshot allows workspace writes.
    let write_ctx = CliExecutionContext::new()
        .with_prompt("implement worker slice")?
        .with_subagent_policy(SubagentExecutionPolicy::ScopedWorkspaceWrite);
    let write_plan = resolver.resolve_with_env_and_context(&codex_writable, env, &write_ctx)?;
    assert_eq!(
        write_plan.subagent_policy(),
        SubagentExecutionPolicy::ScopedWorkspaceWrite
    );
    assert!(
        write_plan
            .args()
            .contains(&OsString::from("agents.enabled=true"))
    );
    assert!(
        write_plan
            .args()
            .contains(&OsString::from("--approve-for-me"))
    );
    assert!(!write_plan.args().contains(&OsString::from("-s")));
    assert!(
        !write_plan
            .args()
            .contains(&OsString::from("workspace-write"))
    );

    // Defense-in-depth clamp: ScopedWorkspaceWrite on a read-only snapshot clamps to ReadOnlyResearch.
    let clamped_codex = resolver.resolve_with_env_and_context(&codex_readonly, env, &write_ctx)?;
    assert_eq!(
        clamped_codex.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    assert!(
        clamped_codex
            .args()
            .contains(&OsString::from("agents.enabled=true"))
    );
    assert!(clamped_codex.args().contains(&OsString::from("read-only")));

    let agy_readonly = sample_snapshot_with_engine_and_write(ws, CliEngine::Agy, false)?;
    let clamped_agy = resolver.resolve_with_env_and_context(&agy_readonly, env, &write_ctx)?;
    assert_eq!(
        clamped_agy.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    Ok(())
}

#[test]
fn read_only_research_policy_clamps_writable_codex_and_agy_snapshots_to_read_only() -> TestResult {
    let ws = WorkspaceId::from_uuid(Uuid::from_u128(0xAC11));
    let resolver = CliExecutableResolver::new()
        .with_codex_binary("/usr/local/bin/codex")
        .with_agy_binary("/usr/local/bin/agy");
    let env = [("PATH", "/usr/bin:/bin")];
    let ro_ctx = CliExecutionContext::new()
        .with_prompt("audit writable repo")?
        .with_subagent_policy(SubagentExecutionPolicy::ReadOnlyResearch);

    let codex_writable = sample_snapshot_with_engine_and_write(ws, CliEngine::Codex, true)?;
    let ro_on_writable_codex =
        resolver.resolve_with_env_and_context(&codex_writable, env, &ro_ctx)?;
    assert_eq!(
        ro_on_writable_codex.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    assert!(
        ro_on_writable_codex
            .args()
            .contains(&OsString::from("agents.enabled=true"))
    );
    assert!(
        ro_on_writable_codex
            .args()
            .contains(&OsString::from("read-only"))
    );
    assert!(
        !ro_on_writable_codex
            .args()
            .contains(&OsString::from("workspace-write"))
    );
    assert!(
        !ro_on_writable_codex
            .args()
            .contains(&OsString::from("--approve-for-me"))
    );

    let agy_writable = sample_snapshot_with_engine_and_write(ws, CliEngine::Agy, true)?;
    let ro_on_writable_agy = resolver.resolve_with_env_and_context(&agy_writable, env, &ro_ctx)?;
    assert_eq!(
        ro_on_writable_agy.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    assert!(
        !ro_on_writable_agy
            .args()
            .contains(&OsString::from("accept-edits"))
    );
    assert!(
        !ro_on_writable_agy
            .args()
            .contains(&OsString::from("--dangerously-skip-permissions"))
    );
    assert!(
        ro_on_writable_agy
            .args()
            .iter()
            .any(|arg| arg.to_string_lossy().contains("write_file(*)"))
    );
    Ok(())
}

#[test]
fn agy_model_and_effort_normalization_prevents_conflicts_and_clamps_unsupported_tiers() {
    // Model normalization strips effort suffixes on known active AGY families when --effort is set
    // and preserves them when no explicit --effort is passed.
    for (raw, has_explicit_reasoning, expected) in [
        ("claude-opus-5-5-high", true, "claude-opus-5-5"),
        ("claude-opus-5-5-high", false, "claude-opus-5-5-high"),
        ("claude-sonnet-5-5-high", true, "claude-sonnet-5-5"),
        ("claude-sonnet-5-5-medium", true, "claude-sonnet-5-5"),
        ("gemini-4-hydrogen-high", true, "gemini-4-hydrogen"),
        ("gemini-4-neon-xhigh", true, "gemini-4-neon"),
        ("gemini-4-carbon-low", true, "gemini-4-carbon"),
        ("gemini-4-argon-high", true, "gemini-4-argon"),
        ("gpt-oss-120b-medium", true, "gpt-oss-120b-medium"),
    ] {
        assert_eq!(
            super::normalize_agy_model_id(raw, has_explicit_reasoning).as_ref(),
            expected,
            "raw={raw} has_explicit_reasoning={has_explicit_reasoning}"
        );
    }

    // Reasoning clamping: denylisted AGY families (claude-*, gemini-4-carbon*, gemini-4-argon*)
    // cap at high while new/non-denylisted AGY models accept xhigh and never emit --effort max.
    for (tier, base_model, expected) in [
        ("low", "claude-opus-5-5", "low"),
        ("medium", "claude-opus-5-5", "medium"),
        ("high", "claude-opus-5-5", "high"),
        ("max", "claude-opus-5-5", "high"),
        ("xhigh", "claude-opus-5-5", "high"),
        ("ultra", "claude-sonnet-5-5", "high"),
        ("extra", "agy/claude-future-6", "high"),
        ("extra", "gemini-4-carbon", "high"),
        ("xhigh", "agy/gemini-4-carbon-preview", "high"),
        ("xhigh", "agy/gemini-4-carbonate", "xhigh"),
        ("max", "gemini-4-argon", "high"),
        ("extra", "gemini-4-hydrogen", "xhigh"),
        ("ultra", "gemini-4-hydrogen", "xhigh"),
        ("max", "gemini-4-hydrogen", "xhigh"),
        ("xhigh", "gemini-4-neon", "xhigh"),
        ("max", "gemini-4-neon", "xhigh"),
        ("extra", "gemini-5-xenon", "xhigh"),
        ("xhigh", "gemini-5-xenon", "xhigh"),
    ] {
        assert_eq!(
            super::normalize_agy_reasoning_tier(tier, base_model),
            expected,
            "tier={tier} base_model={base_model}"
        );
    }

    // Invocation token validation rejects retired models while accepting active catalog models.
    for retired in [
        "gpt-5.6-sol",
        "gpt-5.6-terra",
        "gpt-6-sol",
        "gpt-6-sol-xhigh",
        "gemini-3.8-flash",
        "gemini-3-8-flash-high",
    ] {
        assert!(
            super::validate_model_token(retired).is_err(),
            "retired model {retired} must be rejected"
        );
    }
    for active in ["gpt-6.1-sol", "gpt-6.2-sol", "gemini-4-argon"] {
        assert_eq!(super::validate_model_token(active).ok(), Some(active));
    }
}

#[test]
fn workspace_write_sandbox_adds_ssd_writable_dir_and_read_only_omits_it() -> TestResult {
    let ws = WorkspaceId::from_uuid(Uuid::from_u128(0xAC22));
    let resolver = CliExecutableResolver::new()
        .with_codex_binary("/usr/local/bin/codex")
        .with_agy_binary("/usr/local/bin/agy");
    let env = [("PATH", "/usr/bin:/bin")];
    let write_ctx = CliExecutionContext::new().with_prompt("build and test on ssd")?;
    let ro_ctx = CliExecutionContext::new()
        .with_prompt("audit read-only")?
        .with_subagent_policy(SubagentExecutionPolicy::ReadOnlyResearch);
    let ssd_present = Path::new(FORBIDDEN_SSD_BUILD_PREFIX).is_dir();

    for engine in [CliEngine::Codex, CliEngine::Agy] {
        let writable_snap = sample_snapshot_with_engine_and_write(ws, engine, true)?;
        let write_plan = resolver.resolve_with_env_and_context(&writable_snap, env, &write_ctx)?;
        assert_eq!(
            write_plan
                .args()
                .windows(2)
                .any(|pair| pair[0] == "--add-dir" && pair[1] == FORBIDDEN_SSD_BUILD_PREFIX),
            ssd_present,
            "engine={engine:?} writable sandbox SSD --add-dir mismatch"
        );

        let ro_snap = sample_snapshot_with_engine_and_write(ws, engine, false)?;
        let ro_plan = resolver.resolve_with_env_and_context(&ro_snap, env, &write_ctx)?;
        assert!(
            !ro_plan.args().iter().any(|arg| arg == "--add-dir"),
            "engine={engine:?} read-only snapshot must not emit --add-dir"
        );

        let clamped_plan = resolver.resolve_with_env_and_context(&writable_snap, env, &ro_ctx)?;
        assert!(
            !clamped_plan.args().iter().any(|arg| arg == "--add-dir"),
            "engine={engine:?} ReadOnlyResearch clamp must not emit --add-dir"
        );
    }
    Ok(())
}

fn sample_snapshot_with_perms(
    workspace_id: WorkspaceId,
    engine: CliEngine,
    allow_write: bool,
    allow_shell: bool,
    allow_network: bool,
) -> TestResult<AssignmentExecutionSnapshot> {
    let attempt_key = ExecutionAttemptKey::new(
        workspace_id,
        GoalId::from_uuid(Uuid::from_u128(0xAD01)),
        DagRevisionNumber::new(1)?,
        DagNodeId::from_uuid(Uuid::from_u128(0xAD02)),
        AgentAssignmentId::from_uuid(Uuid::from_u128(0xAD03)),
        1,
    )?;
    let profile_revision = AgentProfileRevision::new(1)?;
    let digest = RolePromptDigest::new([0x55; 32])?;
    let model = match engine {
        CliEngine::Codex => "gpt-6.1-sol",
        CliEngine::Agy | CliEngine::Claude => "claude-opus-5-5",
    };
    let preference = ExecutionPreference::new(
        engine,
        model.to_owned(),
        Some("high".to_owned()),
        vec!["verify".to_owned()],
        Some(digest),
    )?;
    let parts = AssignmentExecutionSnapshotParts {
        snapshot_id: Uuid::from_u128(0xAD04),
        attempt_key,
        activity_id: ActivityId::from_uuid(Uuid::from_u128(0xAD05)),
        profile_id: AgentProfileId::from_uuid(Uuid::from_u128(0xAD06))?,
        profile_revision,
        resolved_engine: engine,
        resolved_model: model.to_owned(),
        resolved_reasoning: Some("high".to_owned()),
        role_prompt_digest: Some(digest),
        worktree: ForgeWorktreeRef::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?,
        lease: LeaseRef::new(Uuid::from_u128(0xAD07), 1, 1_700_000_060_000)?,
        mcp_grant: None,
        permissions: ExecutionPermissions::new(allow_write, allow_shell, allow_network),
        timeouts: ExecutionTimeouts::new(1_000, 5_000, 300)?,
        committed_at_ms: 1_700_000_002_000,
    };
    Ok(AssignmentExecutionSnapshot::resolve_from_profile(
        parts,
        Some(&preference),
        profile_revision,
    )?)
}

#[test]
fn unsandboxed_full_access_unlocks_readonly_verifier_and_fails_closed_without_network() -> TestResult
{
    let ws = WorkspaceId::from_uuid(Uuid::from_u128(0xAD10));
    let resolver = CliExecutableResolver::new()
        .with_codex_binary("/usr/local/bin/codex")
        .with_agy_binary("/usr/local/bin/agy");
    let env = [("PATH", "/usr/bin:/bin")];
    let full_ctx = CliExecutionContext::new()
        .with_prompt("verify diffs and run ssd cargo tests")?
        .with_subagent_policy(SubagentExecutionPolicy::ReadOnlyResearch)
        .with_unsandboxed_full_access(true);

    // 1. Sealed read-only Verifier snapshot under Full access (write=false, shell=true, net=true)
    //    emits unsandboxed Full access flags on both Codex and Agy (without `--mode auto`).
    let codex_verifier_full = sample_snapshot_with_perms(ws, CliEngine::Codex, false, true, true)?;
    let codex_plan = resolver.resolve_with_env_and_context(&codex_verifier_full, env, &full_ctx)?;
    assert_eq!(
        codex_plan.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    assert!(
        codex_plan
            .args()
            .iter()
            .any(|a| a == "--dangerously-bypass-approvals-and-sandbox")
    );
    assert!(codex_plan.args().iter().any(|a| a == "danger-full-access"));
    assert!(!codex_plan.args().iter().any(|a| a == "read-only"));

    let agy_verifier_full = sample_snapshot_with_perms(ws, CliEngine::Agy, false, true, true)?;
    let agy_plan = resolver.resolve_with_env_and_context(&agy_verifier_full, env, &full_ctx)?;
    assert_eq!(
        agy_plan.subagent_policy(),
        SubagentExecutionPolicy::ReadOnlyResearch
    );
    assert!(
        agy_plan
            .args()
            .iter()
            .any(|a| a == "--dangerously-skip-permissions")
    );
    assert!(!agy_plan.args().iter().any(|a| a == "--mode"));
    assert!(!agy_plan.args().iter().any(|a| a == "auto"));
    assert!(!agy_plan.args().iter().any(|a| a == "--sandbox"));

    // 2. Fail-closed defense-in-depth: without allow_network on the sealed snapshot,
    //    unsandboxed_full_access MUST stay sandboxed on both engines.
    let codex_no_net = sample_snapshot_with_perms(ws, CliEngine::Codex, false, true, false)?;
    let codex_clamped = resolver.resolve_with_env_and_context(&codex_no_net, env, &full_ctx)?;
    assert!(codex_clamped.args().iter().any(|a| a == "read-only"));
    assert!(
        !codex_clamped
            .args()
            .iter()
            .any(|a| a == "--dangerously-bypass-approvals-and-sandbox")
    );
    assert!(
        codex_clamped
            .args()
            .iter()
            .any(|a| a == "web_search=\"disabled\"")
    );

    // 3. Verifier Approve-for-me on Agy: sandboxed + SSD --add-dir + verification commands + unsandboxed(*) denied.
    let verifier_ssd_ctx = CliExecutionContext::new()
        .with_prompt("verify under approve-for-me")?
        .with_allow_ssd_build_dir(true);
    let agy_approve = sample_snapshot_with_perms(ws, CliEngine::Agy, false, true, false)?;
    let agy_approve_plan =
        resolver.resolve_with_env_and_context(&agy_approve, env, &verifier_ssd_ctx)?;
    assert!(agy_approve_plan.args().iter().any(|a| a == "--sandbox"));
    assert_eq!(
        agy_approve_plan
            .args()
            .windows(2)
            .any(|p| p[0] == "--add-dir" && p[1] == FORBIDDEN_SSD_BUILD_PREFIX),
        Path::new(FORBIDDEN_SSD_BUILD_PREFIX).is_dir()
    );
    let settings = agy_approve_plan
        .args()
        .windows(2)
        .find(|p| p[0] == "--settings")
        .map(|p| p[1].to_string_lossy().into_owned())
        .ok_or("missing --settings")?;
    assert!(settings.contains("unsandboxed(*)"));
    assert!(settings.contains("command(codegraph *)"));
    assert!(settings.contains("command(.codex/rust-ssd *)"));
    assert!(settings.contains("command(cargo test*)"));

    // Ask-for-approval (shell=false) must NOT emit --add-dir even with allow_ssd_build_dir(true).
    let agy_no_shell = sample_snapshot_with_perms(ws, CliEngine::Agy, false, false, false)?;
    let agy_no_shell_plan =
        resolver.resolve_with_env_and_context(&agy_no_shell, env, &verifier_ssd_ctx)?;
    assert!(!agy_no_shell_plan.args().iter().any(|a| a == "--add-dir"));
    Ok(())
}

#[test]
fn local_invocation_forwards_codex_dash_i_and_agy_add_dir_with_attached_images_header() -> TestResult
{
    struct NonSsdMediaDir(PathBuf);
    impl Drop for NonSsdMediaDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let ws_id = WorkspaceId::from_uuid(Uuid::from_u128(0xABCD));
    let media_dir =
        NonSsdMediaDir(PathBuf::from("/tmp").join(format!("media-mm-{}", Uuid::now_v7())));
    fs::create_dir_all(&media_dir.0)?;
    let png_a = media_dir.0.join("a.png");
    let webp_b = media_dir.0.join("b.webp");
    let svg_bad = media_dir.0.join("bad.png");
    let symlink_bad = media_dir.0.join("link.png");
    fs::write(&png_a, b"\x89PNG\r\n\x1a\npng-payload")?;
    fs::write(&webp_b, b"RIFF\x12\x00\x00\x00WEBPwebp-payload")?;
    fs::write(&svg_bad, b"<svg><script>alert(1)</script></svg>")?;
    symlink(&png_a, &symlink_bad)?;

    let canonical_a = fs::canonicalize(&png_a)?.to_string_lossy().into_owned();
    let canonical_b = fs::canonicalize(&webp_b)?.to_string_lossy().into_owned();
    let canonical_media_dir = fs::canonicalize(&media_dir.0)?
        .to_string_lossy()
        .into_owned();

    // Reject spoofed SVG, symlink, SSD path, and >4 images.
    let bad_cases: [Vec<String>; 4] = [
        vec![svg_bad.to_string_lossy().into_owned()],
        vec![symlink_bad.to_string_lossy().into_owned()],
        vec!["/Volumes/256.SSD/RustBuild/forbidden.png".to_owned()],
        vec![
            canonical_a.clone(),
            canonical_b.clone(),
            canonical_a.clone(),
            canonical_b.clone(),
            canonical_a.clone(),
        ],
    ];
    for bad in bad_cases {
        assert!(CliExecutionContext::new().with_image_paths(&bad).is_err());
    }

    let ctx = CliExecutionContext::new()
        .with_prompt("Analyze the attached UI screenshot.")?
        .with_image_paths(&[
            png_a.to_string_lossy().into_owned(),
            webp_b.to_string_lossy().into_owned(),
        ])?;
    let resolver = CliExecutableResolver::new();
    let env = [("PATH", "/usr/bin:/bin")];

    // Codex: `-i <canonical_path>` for each image BEFORE `-- <prompt>`.
    let codex_snap = sample_snapshot_with_perms(ws_id, CliEngine::Codex, false, true, false)?;
    let codex_plan = resolver.resolve_with_env_and_context(&codex_snap, env, &ctx)?;
    let codex_args: Vec<String> = codex_plan
        .args()
        .iter()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let sep_pos = codex_args
        .iter()
        .position(|a| a == "--")
        .ok_or("missing -- separator")?;
    let i_positions: Vec<usize> = codex_args
        .iter()
        .enumerate()
        .filter_map(|(idx, arg)| (arg == "-i").then_some(idx))
        .collect();
    assert_eq!(i_positions.len(), 2);
    assert!(i_positions.iter().all(|&pos| pos + 1 < sep_pos));
    assert_eq!(codex_args[i_positions[0] + 1], canonical_a);
    assert_eq!(codex_args[i_positions[1] + 1], canonical_b);
    assert_eq!(
        codex_args[sep_pos + 1],
        "Analyze the attached UI screenshot."
    );

    // Agy: deduplicated `--add-dir <canonical_media_dir>`, `--sandbox --settings`, and `[ATTACHED_IMAGES]` header.
    let agy_snap = sample_snapshot_with_perms(ws_id, CliEngine::Agy, false, true, false)?;
    let agy_plan = resolver.resolve_with_env_and_context(&agy_snap, env, &ctx)?;
    let agy_args: Vec<String> = agy_plan
        .args()
        .iter()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let add_dir_hits: Vec<&String> = agy_args
        .windows(2)
        .filter(|pair| pair[0] == "--add-dir" && pair[1] == canonical_media_dir)
        .map(|pair| &pair[1])
        .collect();
    assert_eq!(add_dir_hits.len(), 1);
    assert!(agy_args.iter().any(|a| a == "--sandbox"));
    let print_arg = agy_args
        .iter()
        .find(|a| a.starts_with("--print="))
        .ok_or("missing --print arg")?;
    assert!(print_arg.starts_with("--print=[ATTACHED_IMAGES]\n"));
    assert!(print_arg.contains(&format!("- {canonical_a}\n")));
    assert!(print_arg.contains(&format!("- {canonical_b}\n")));
    assert!(print_arg.ends_with("\n\nAnalyze the attached UI screenshot."));
    Ok(())
}

#[test]
fn runtime_excluded_build_root_rejects_cli_binary_and_worktree_paths() -> TestResult {
    let ws_id = WorkspaceId::from_uuid(Uuid::from_u128(0xABCD));
    let snap = sample_snapshot(ws_id)?;
    let env = [("PATH", "/usr/bin:/bin")];

    let resolver_bad_bin = CliExecutableResolver::new()
        .with_excluded_build_root(Some(PathBuf::from("/Volumes/ExternalSSD/RustBuild")))
        .with_codex_binary("/Volumes/ExternalSSD/RustBuild/bin/codex");
    assert!(matches!(
        resolver_bad_bin.resolve_with_env(&snap, env),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(_))
    ));

    let worktree_parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let resolver_bad_wt =
        CliExecutableResolver::new().with_excluded_build_root(Some(worktree_parent));
    assert!(matches!(
        resolver_bad_wt.resolve_with_env(&snap, env),
        Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(_))
    ));
    Ok(())
}

fn resolve_args(
    resolver: &CliExecutableResolver,
    snapshot: &AssignmentExecutionSnapshot,
    ctx: &CliExecutionContext,
) -> TestResult<Vec<String>> {
    let plan = resolver.resolve_with_env_and_context(snapshot, [("PATH", "/usr/bin:/bin")], ctx)?;
    Ok(plan
        .args()
        .iter()
        .map(|a| a.to_string_lossy().into_owned())
        .collect())
}

#[test]
fn claude_argv_permissions_effort_and_agy_prefix_normalization() -> TestResult {
    let ws_id = WorkspaceId::from_uuid(Uuid::from_u128(0xC1AE));
    let resolver = CliExecutableResolver::new()
        .with_json_stream(true)
        .with_claude_binary("/bin/sh")
        .with_agy_binary("/bin/sh");
    let ctx = CliExecutionContext::new().with_prompt("inspect contract")?;

    let ro_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Claude, false, false, false)?,
        &ctx,
    )?;
    assert_eq!(
        ro_args[0..8],
        [
            "-p",
            "--output-format",
            "stream-json",
            "--verbose",
            "--safe-mode",
            "--no-session-persistence",
            "--model",
            "claude-opus-5-5"
        ]
    );
    assert!(ro_args.windows(2).any(|p| p == ["--effort", "high"]));
    assert!(
        ro_args
            .windows(2)
            .any(|p| p == ["--permission-mode", "dontAsk"])
    );
    assert!(
        ro_args
            .windows(2)
            .any(|p| p == ["--tools", "Read,Glob,Grep"])
    );
    assert!(
        ro_args
            .windows(2)
            .any(|p| p == ["--disallowedTools", "WebSearch,WebFetch"])
    );
    assert_eq!(&ro_args[ro_args.len() - 2..], ["--", "inspect contract"]);

    let ww_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Claude, true, true, false)?,
        &ctx,
    )?;
    assert!(
        ww_args
            .windows(2)
            .any(|p| p == ["--permission-mode", "acceptEdits"])
    );
    assert!(ww_args.windows(2).any(|p| {
        p == [
            "--allowedTools",
            "Read,Glob,Grep,Edit,Write,NotebookEdit,Bash",
        ]
    }));
    assert!(
        ww_args
            .windows(2)
            .any(|p| p == ["--disallowedTools", "WebSearch,WebFetch"])
    );

    let fa_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Claude, true, true, true)?,
        &ctx,
    )?;
    assert!(
        fa_args
            .windows(2)
            .any(|p| p == ["--permission-mode", "bypassPermissions"])
    );
    assert!(
        fa_args
            .iter()
            .any(|a| a == "--dangerously-skip-permissions")
    );
    assert!(!fa_args.iter().any(|a| a == "--disallowedTools"));

    assert_eq!(super::normalize_claude_reasoning_tier("minimal"), "low");
    assert_eq!(super::normalize_claude_reasoning_tier("extra"), "xhigh");
    assert_eq!(super::normalize_claude_reasoning_tier("ultra"), "max");
    assert_eq!(
        super::normalize_agy_model_id("agy/claude-opus-5-5", true).as_ref(),
        "claude-opus-5-5"
    );
    assert_eq!(
        super::normalize_agy_model_id("agy/claude-sonnet-5-5", false).as_ref(),
        "claude-sonnet-5-5"
    );
    Ok(())
}

#[test]
fn validate_model_token_rejects_flag_injection_after_provider_prefix() {
    for bad in [
        "-model",
        "--danger",
        "agy/-flag",
        "AGY/--settings",
        "claude/-p",
        "CLAUDE/--dangerously-skip-permissions",
        "agy/",
        "claude/",
    ] {
        assert!(
            matches!(
                super::validate_model_token(bad),
                Err(ExecutionSupervisorError::InvalidCliArgument { field: "model" })
            ),
            "expected InvalidCliArgument for {bad:?}"
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn mcp_servers_synthesize_agy_claude_and_codex_args_while_empty_preserves_legacy_contract()
-> TestResult {
    use super::{DagRunMcpAccessClass, DagRunMcpServerSpec, DagRunMcpTransport};

    let ws_id = WorkspaceId::from_uuid(Uuid::from_u128(0xC201));
    let resolver = CliExecutableResolver::new()
        .with_json_stream(true)
        .with_codex_binary("/bin/sh")
        .with_agy_binary("/bin/sh")
        .with_claude_binary("/bin/sh");
    let servers = vec![
        DagRunMcpServerSpec {
            server_id: "alexandria".to_owned(),
            transport: DagRunMcpTransport::Stdio {
                command: "/Users/imhaneul/.local/bin/heterarchy-alexandria-mcp".to_owned(),
                args: vec!["--workspace".to_owned(), "/tmp/ws".to_owned()],
            },
            access_class: DagRunMcpAccessClass::ReadOnly,
        },
        DagRunMcpServerSpec {
            server_id: "sky-backcraft".to_owned(),
            transport: DagRunMcpTransport::StreamableHttp {
                url: "http://127.0.0.1:8787/mcp".to_owned(),
            },
            access_class: DagRunMcpAccessClass::WriteCapable,
        },
    ];
    let ctx_with_mcp = CliExecutionContext::new()
        .with_prompt("inspect with MCP")?
        .with_mcp_servers(servers.clone())?;
    let ctx_empty = CliExecutionContext::new().with_prompt("inspect without MCP")?;

    // Agy read-only: emits mcp(<id>/*) in allow and omits mcp(*) from deny.
    let agy_ro_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Agy, false, true, false)?,
        &ctx_with_mcp,
    )?;
    let agy_ro_settings_raw = agy_ro_args
        .windows(2)
        .find_map(|p| (p[0] == "--settings").then_some(p[1].as_str()))
        .ok_or("missing Agy read-only --settings")?;
    let agy_ro_settings: serde_json::Value = serde_json::from_str(agy_ro_settings_raw)?;
    let ro_allow = agy_ro_settings["permissions"]["allow"]
        .as_array()
        .ok_or("missing permissions.allow")?;
    let ro_deny = agy_ro_settings["permissions"]["deny"]
        .as_array()
        .ok_or("missing permissions.deny")?;
    assert!(ro_allow.contains(&serde_json::json!("mcp(alexandria/*)")));
    assert!(ro_allow.contains(&serde_json::json!("mcp(sky-backcraft/*)")));
    assert!(!ro_deny.contains(&serde_json::json!("mcp(*)")));

    // Agy empty MCP read-only: keeps legacy explicit mcp(*) deny.
    let agy_ro_empty_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Agy, false, true, false)?,
        &ctx_empty,
    )?;
    let agy_ro_empty_raw = agy_ro_empty_args
        .windows(2)
        .find_map(|p| (p[0] == "--settings").then_some(p[1].as_str()))
        .ok_or("missing legacy Agy read-only --settings")?;
    let agy_ro_empty: serde_json::Value = serde_json::from_str(agy_ro_empty_raw)?;
    assert!(
        agy_ro_empty["permissions"]["deny"]
            .as_array()
            .ok_or("missing legacy deny")?
            .contains(&serde_json::json!("mcp(*)"))
    );

    // Agy workspace-write (even with allow_local_shell=false): emits --settings with mcp(...) and NO command(*).
    let agy_ww_noshell_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Agy, true, false, false)?,
        &ctx_with_mcp,
    )?;
    let agy_ww_raw = agy_ww_noshell_args
        .windows(2)
        .find_map(|p| (p[0] == "--settings").then_some(p[1].as_str()))
        .ok_or("missing Agy workspace-write --settings")?;
    let agy_ww_settings: serde_json::Value = serde_json::from_str(agy_ww_raw)?;
    let ww_allow = agy_ww_settings["permissions"]["allow"]
        .as_array()
        .ok_or("missing ww allow")?;
    let ww_deny = agy_ww_settings["permissions"]["deny"]
        .as_array()
        .ok_or("missing ww deny")?;
    assert!(ww_allow.contains(&serde_json::json!("mcp(alexandria/*)")));
    assert!(ww_allow.contains(&serde_json::json!("mcp(sky-backcraft/*)")));
    assert!(!ww_allow.contains(&serde_json::json!("command(*)")));
    assert!(!ww_deny.contains(&serde_json::json!("mcp(*)")));

    // Claude read-only & workspace-write: omits --safe-mode and appends mcp__<id>__* to --allowedTools.
    let claude_ro_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Claude, false, false, false)?,
        &ctx_with_mcp,
    )?;
    assert!(!claude_ro_args.iter().any(|a| a == "--safe-mode"));
    assert!(
        claude_ro_args
            .windows(2)
            .any(|p| p == ["--tools", "Read,Glob,Grep"])
    );
    assert!(claude_ro_args.windows(2).any(|p| {
        p == [
            "--allowedTools",
            "Read,Glob,Grep,mcp__alexandria__*,mcp__sky-backcraft__*",
        ]
    }));

    let claude_ww_args = resolve_args(
        &resolver,
        &sample_snapshot_with_perms(ws_id, CliEngine::Claude, true, true, false)?,
        &ctx_with_mcp,
    )?;
    assert!(!claude_ww_args.iter().any(|a| a == "--safe-mode"));
    assert!(claude_ww_args.windows(2).any(|p| {
        p == [
            "--allowedTools",
            "Read,Glob,Grep,Edit,Write,NotebookEdit,Bash,mcp__alexandria__*,mcp__sky-backcraft__*",
        ]
    }));

    // Codex: emits mcp_servers.<id>.* overrides immediately after mcp_servers={} as valid TOML.
    let codex_plan = resolver.resolve_with_env_and_context(
        &sample_snapshot_with_perms(ws_id, CliEngine::Codex, true, true, false)?,
        [("PATH", "/usr/bin:/bin")],
        &ctx_with_mcp,
    )?;
    assert_eq!(codex_plan.mcp_servers(), servers.as_slice());
    let codex_args: Vec<String> = codex_plan
        .args()
        .iter()
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    let c_values: Vec<&str> = codex_args
        .windows(2)
        .filter_map(|p| (p[0] == "-c").then_some(p[1].as_str()))
        .collect();
    let clear_pos = c_values
        .iter()
        .position(|v| *v == "mcp_servers={}")
        .ok_or("missing mcp_servers={}")?;
    assert_eq!(
        c_values[clear_pos + 1],
        "mcp_servers.alexandria.command=\"/Users/imhaneul/.local/bin/heterarchy-alexandria-mcp\""
    );
    assert_eq!(
        c_values[clear_pos + 2],
        "mcp_servers.alexandria.args=[\"--workspace\",\"/tmp/ws\"]"
    );
    assert_eq!(
        c_values[clear_pos + 3],
        "mcp_servers.sky-backcraft.url=\"http://127.0.0.1:8787/mcp\""
    );
    for toml_entry in &c_values[clear_pos + 1..=clear_pos + 3] {
        let parsed: toml::Value = toml::from_str(toml_entry)?;
        assert!(parsed.get("mcp_servers").is_some());
    }
    Ok(())
}

#[test]
#[allow(clippy::too_many_lines)]
fn mcp_server_validation_rejects_invalid_ids_duplicates_ssd_paths_and_malformed_transports()
-> TestResult {
    use super::{
        DagRunMcpAccessClass, DagRunMcpServerSpec, DagRunMcpTransport,
        parse_dag_run_mcp_server_spec_with_excluded,
    };

    struct BadCase<'a> {
        id: &'a str,
        transport: &'a str,
        cmd: Option<&'a str>,
        args: &'a [&'a str],
        url: Option<&'a str>,
    }

    // >16 servers rejected.
    let too_many: Vec<DagRunMcpServerSpec> = (0..17)
        .map(|idx| DagRunMcpServerSpec {
            server_id: format!("srv-{idx}"),
            transport: DagRunMcpTransport::StreamableHttp {
                url: format!("http://127.0.0.1:87{idx:02}/mcp"),
            },
            access_class: DagRunMcpAccessClass::ReadOnly,
        })
        .collect();
    assert!(
        CliExecutionContext::new()
            .with_mcp_servers(too_many)
            .is_err()
    );

    // Duplicate server_id rejected.
    let dup = vec![
        DagRunMcpServerSpec {
            server_id: "alexandria".to_owned(),
            transport: DagRunMcpTransport::StreamableHttp {
                url: "http://127.0.0.1:8787/mcp".to_owned(),
            },
            access_class: DagRunMcpAccessClass::ReadOnly,
        },
        DagRunMcpServerSpec {
            server_id: "alexandria".to_owned(),
            transport: DagRunMcpTransport::StreamableHttp {
                url: "http://127.0.0.1:8788/mcp".to_owned(),
            },
            access_class: DagRunMcpAccessClass::WriteCapable,
        },
    ];
    assert!(CliExecutionContext::new().with_mcp_servers(dup).is_err());

    // Bad IDs, bad commands, SSD path, control chars, mismatched fields, bad URLs.
    let bad_specs = [
        BadCase {
            id: "BadUpper",
            transport: "streamable_http",
            cmd: None,
            args: &[],
            url: Some("http://127.0.0.1:8787/mcp"),
        },
        BadCase {
            id: "alexandria",
            transport: "stdio",
            cmd: Some("/Volumes/256.SSD/RustBuild/bin/mcp"),
            args: &[],
            url: None,
        },
        BadCase {
            id: "alexandria",
            transport: "stdio",
            cmd: Some("relative/mcp"),
            args: &[],
            url: None,
        },
        BadCase {
            id: "alexandria",
            transport: "stdio",
            cmd: Some("/usr/local/bin/mcp"),
            args: &["--bad\0arg"],
            url: None,
        },
        BadCase {
            id: "alexandria",
            transport: "stdio",
            cmd: Some("/usr/local/bin/mcp"),
            args: &[],
            url: Some("http://127.0.0.1:8787/mcp"),
        },
        BadCase {
            id: "codegraph",
            transport: "streamable_http",
            cmd: None,
            args: &["--extra"],
            url: Some("http://127.0.0.1:8787/mcp"),
        },
        BadCase {
            id: "codegraph",
            transport: "streamable_http",
            cmd: None,
            args: &[],
            url: Some("file:///etc/passwd"),
        },
        BadCase {
            id: "codegraph",
            transport: "streamable_http",
            cmd: None,
            args: &[],
            url: Some("http://127.0.0.1:8787/bad space"),
        },
    ];
    for case in bad_specs {
        let args: Vec<String> = case.args.iter().map(|s| (*s).to_owned()).collect();
        assert!(
            parse_dag_run_mcp_server_spec_with_excluded(
                case.id,
                case.transport,
                case.cmd,
                &args,
                case.url,
                "read_only",
                None
            )
            .is_err(),
            "expected rejection for id={} transport={} cmd={:?} url={:?}",
            case.id,
            case.transport,
            case.cmd,
            case.url
        );
    }

    // Runtime excluded_build_root also rejects MCP stdio commands under that root at resolve time.
    let ws_id = WorkspaceId::from_uuid(Uuid::from_u128(0xC202));
    let ctx = CliExecutionContext::new()
        .with_prompt("test excluded root")?
        .with_mcp_servers(vec![DagRunMcpServerSpec {
            server_id: "custom-mcp".to_owned(),
            transport: DagRunMcpTransport::Stdio {
                command: "/Volumes/CustomBuild/bin/mcp".to_owned(),
                args: Vec::new(),
            },
            access_class: DagRunMcpAccessClass::ReadOnly,
        }])?;
    let resolver = CliExecutableResolver::new()
        .with_excluded_build_root(Some(PathBuf::from("/Volumes/CustomBuild")))
        .with_codex_binary("/bin/sh");
    assert!(
        resolver
            .resolve_with_env_and_context(
                &sample_snapshot(ws_id)?,
                [("PATH", "/usr/bin:/bin")],
                &ctx,
            )
            .is_err()
    );
    Ok(())
}
