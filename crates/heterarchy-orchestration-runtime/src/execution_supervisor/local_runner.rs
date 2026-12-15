//! Safe Unix process-group runner using `CommandExt::process_group(0)`,
//! OS boot identity checks, `/bin/ps` ownership verification, and `/bin/kill`
//! process-group termination without `unsafe` or `libc`.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::ffi::OsString;
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use heterarchy_orchestration_operations::{AssignmentExecutionSnapshot, ProcessOwnershipIdentity};
use heterarchy_orchestration_sessions::CliEngine;

use super::invocation::{
    CliExecutableResolver, CliExecutionContext, CliInvocationPlan, CommandOverride,
    DagRunMcpServerSpec, DagRunMcpTransport, SubagentExecutionPolicy, is_allowed_tmpdir,
    is_inside_worktree,
};
use super::snapshot_output::SnapshotOutputStore;
use super::{
    EphemeralRuntimeDir, ExecutionCancellation, ExecutionRunner, ExecutionSupervisorError,
    OwnershipVerification, SnapshotCliEvents, SnapshotOutputChunk, SnapshotOutputError,
    SpawnedProcessHandle, TerminationDisposition,
};

const PS_BINARY: &str = "/bin/ps";
const KILL_BINARY: &str = "/bin/kill";
const MACOS_SYSCTL_BINARY: &str = "/usr/sbin/sysctl";
const LINUX_BOOT_ID_PATH: &str = "/proc/sys/kernel/random/boot_id";
pub(super) const IMMEDIATE_EXIT_START_TIME: &str = "exited-immediately";
const GROUP_POLL_INTERVAL: Duration = Duration::from_millis(10);
const UNCONFIRMED_SPAWN_TERM_GRACE: Duration = Duration::from_millis(50);
const POST_SIGKILL_REAP_TIMEOUT: Duration = Duration::from_millis(500);
const AGY_STARTUP_STAGGER: Duration = Duration::from_millis(500);

/// Configuration for [`LocalProcessRunner`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocalProcessRunnerConfig {
    resolver: CliExecutableResolver,
    boot_id_override: Option<String>,
    runner_addr: Option<SocketAddr>,
    snapshot_output_dir: Option<PathBuf>,
}

impl LocalProcessRunnerConfig {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_resolver(mut self, resolver: CliExecutableResolver) -> Self {
        self.resolver = resolver;
        self
    }

    #[must_use]
    pub fn with_codex_binary<P: Into<PathBuf>>(mut self, binary: P) -> Self {
        self.resolver = self.resolver.with_codex_binary(binary);
        self
    }

    #[must_use]
    pub fn with_agy_binary<P: Into<PathBuf>>(mut self, binary: P) -> Self {
        self.resolver = self.resolver.with_agy_binary(binary);
        self
    }

    #[must_use]
    pub fn with_claude_binary<P: Into<PathBuf>>(mut self, binary: P) -> Self {
        self.resolver = self.resolver.with_claude_binary(binary);
        self
    }

    #[must_use]
    pub fn with_json_stream(mut self, json_stream: bool) -> Self {
        self.resolver = self.resolver.with_json_stream(json_stream);
        self
    }

    #[must_use]
    pub fn with_command_override(mut self, command_override: CommandOverride) -> Self {
        self.resolver = self.resolver.with_command_override(command_override);
        self
    }

    /// Override the observed host boot identifier for deterministic cross-boot
    /// recovery tests.
    #[must_use]
    pub fn with_boot_id_override<S: Into<String>>(mut self, boot_id: S) -> Self {
        self.boot_id_override = Some(boot_id.into());
        self
    }

    /// Configure the optional loopback `heterarchy-runner` daemon address.
    #[must_use]
    pub const fn with_runner_addr(mut self, runner_addr: Option<SocketAddr>) -> Self {
        self.runner_addr = runner_addr;
        self
    }

    /// Configure an optional host-local directory for persisting completed
    /// execution snapshot outputs across daemon restarts.
    #[must_use]
    pub fn with_snapshot_output_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.snapshot_output_dir = dir;
        self
    }

    #[must_use]
    pub const fn resolver(&self) -> &CliExecutableResolver {
        &self.resolver
    }

    #[must_use]
    pub const fn runner_addr(&self) -> Option<SocketAddr> {
        self.runner_addr
    }

    #[must_use]
    pub fn snapshot_output_dir(&self) -> Option<&Path> {
        self.snapshot_output_dir.as_deref()
    }
}

/// Safe local Unix process-group runner (`unsafe_code = "forbid"`).
#[derive(Debug, Clone)]
pub struct LocalProcessRunner {
    runtime: Arc<LocalProcessRuntime>,
}
#[derive(Debug)]
struct LocalProcessRuntime {
    config: LocalProcessRunnerConfig,
    resolver: Mutex<CliExecutableResolver>,
    output_store: SnapshotOutputStore,
    agy_next_spawn_at: Mutex<Option<Instant>>,
}

impl Default for LocalProcessRunner {
    fn default() -> Self {
        Self::new(LocalProcessRunnerConfig::default())
    }
}

impl LocalProcessRunner {
    #[must_use]
    pub fn new(config: LocalProcessRunnerConfig) -> Self {
        let output_store =
            SnapshotOutputStore::with_persistence_dir(config.snapshot_output_dir.clone());
        let resolver = Mutex::new(config.resolver.clone());
        let runtime = Arc::new(LocalProcessRuntime {
            config,
            resolver,
            output_store,
            agy_next_spawn_at: Mutex::new(None),
        });
        Self { runtime }
    }

    #[must_use]
    pub fn config(&self) -> &LocalProcessRunnerConfig {
        &self.runtime.config
    }

    /// Return the configured loopback `heterarchy-runner` daemon address, if any.
    #[must_use]
    pub fn runner_addr(&self) -> Option<SocketAddr> {
        self.runtime.config.runner_addr
    }

    /// Read the active [`CliExecutableResolver`] shared across all clones of
    /// this runner.
    ///
    /// # Errors
    /// Returns [`ExecutionSupervisorError::CatalogPoisoned`] if the shared resolver lock is poisoned.
    pub fn current_resolver(&self) -> Result<CliExecutableResolver, ExecutionSupervisorError> {
        let guard = self
            .runtime
            .resolver
            .lock()
            .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?;
        Ok(guard.clone())
    }

    /// Atomically replace the active [`CliExecutableResolver`] (`codex` path,
    /// `agy` path, and `json_stream` flag) for all subsequent launches.
    ///
    /// # Errors
    /// Returns [`ExecutionSupervisorError::CatalogPoisoned`] if the shared resolver lock is poisoned.
    pub fn reconfigure_resolver(
        &self,
        resolver: CliExecutableResolver,
    ) -> Result<CliExecutableResolver, ExecutionSupervisorError> {
        let mut guard = self
            .runtime
            .resolver
            .lock()
            .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?;
        *guard = resolver.clone();
        Ok(resolver)
    }

    /// Read the bounded output captured for one exact execution snapshot.
    ///
    /// # Errors
    /// Returns an error when the output state is poisoned or `from_offset` is ahead of capture or not
    /// on a UTF-8 boundary.
    pub fn read_snapshot_output(
        &self,
        snapshot_id: uuid::Uuid,
        attempt_key: heterarchy_orchestration_operations::ExecutionAttemptKey,
        from_offset: u64,
    ) -> Result<Option<SnapshotOutputChunk>, SnapshotOutputError> {
        self.runtime
            .output_store
            .read(snapshot_id, attempt_key, from_offset)
    }
    /// Read the ordered parsed CLI event snapshot for one execution snapshot.
    ///
    /// # Errors
    /// Returns an error if the snapshot output state lock is poisoned.
    pub fn read_cli_events(
        &self,
        snapshot_id: uuid::Uuid,
    ) -> Result<Option<SnapshotCliEvents>, SnapshotOutputError> {
        self.runtime.output_store.read_cli_events(snapshot_id)
    }

    /// Purge bounded execution snapshot outputs from both RAM and on-disk storage.
    ///
    /// # Errors
    /// Returns an error if the output store lock is poisoned or disk removal fails.
    pub fn purge_snapshot_outputs(
        &self,
        snapshot_ids: &[uuid::Uuid],
    ) -> Result<usize, SnapshotOutputError> {
        self.runtime.output_store.purge_snapshots(snapshot_ids)
    }
    fn effective_boot_id(&self) -> Result<String, ExecutionSupervisorError> {
        if let Some(override_id) = &self.runtime.config.boot_id_override {
            let trimmed = override_id.trim();
            if trimmed.is_empty() {
                return Err(ExecutionSupervisorError::BootIdUnavailable(
                    "configured boot_id_override is empty".to_owned(),
                ));
            }
            return Ok(trimmed.to_owned());
        }
        current_system_boot_id()
    }

    fn wait_for_agy_startup_slot(
        &self,
        cancellation: &ExecutionCancellation,
    ) -> Result<(), ExecutionSupervisorError> {
        if cancellation.is_cancelled() {
            return Err(ExecutionSupervisorError::CancelledBeforeSpawn);
        }
        let target_instant = {
            let mut guard = self
                .runtime
                .agy_next_spawn_at
                .lock()
                .map_err(|_| ExecutionSupervisorError::CatalogPoisoned)?;
            let now = Instant::now();
            let scheduled = match *guard {
                Some(next_allowed) if next_allowed > now => next_allowed,
                _ => now,
            };
            *guard = Some(scheduled + AGY_STARTUP_STAGGER);
            scheduled
        };
        loop {
            if cancellation.is_cancelled() {
                return Err(ExecutionSupervisorError::CancelledBeforeSpawn);
            }
            let now = Instant::now();
            if now >= target_instant {
                return Ok(());
            }
            let remaining = target_instant.saturating_duration_since(now);
            if cancellation.sleep_or_cancelled(remaining) {
                return Err(ExecutionSupervisorError::CancelledBeforeSpawn);
            }
        }
    }
}

impl ExecutionRunner for LocalProcessRunner {
    fn current_boot_id(&self) -> Result<String, ExecutionSupervisorError> {
        self.effective_boot_id()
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
        self.spawn_prepared_with_context_and_cancellation(
            snapshot,
            context,
            &ExecutionCancellation::new(),
        )
    }

    fn spawn_prepared_with_context_and_cancellation(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
        cancellation: &ExecutionCancellation,
    ) -> Result<SpawnedProcessHandle, ExecutionSupervisorError> {
        if cancellation.is_cancelled() {
            return Err(ExecutionSupervisorError::CancelledBeforeSpawn);
        }
        let resolver = self.current_resolver()?;
        if !resolver.is_engine_enabled(snapshot.resolved_engine()) {
            return Err(ExecutionSupervisorError::CliProviderDisabled {
                engine: snapshot.resolved_engine(),
            });
        }
        let mut plan = resolver.resolve_with_context(snapshot, context)?;
        let ephemeral_dir = if snapshot.resolved_engine() == CliEngine::Agy
            && resolver.command_override().is_none()
        {
            self.wait_for_agy_startup_slot(cancellation)?;
            let isolated_dir = prepare_isolated_agy_gemini_dir(&plan, snapshot.snapshot_id())?;
            plan.prepend_args([
                OsString::from("--gemini_dir"),
                isolated_dir.path().as_os_str().to_os_string(),
            ]);
            Some(isolated_dir)
        } else if snapshot.resolved_engine() == CliEngine::Claude
            && !plan.mcp_servers().is_empty()
            && resolver.command_override().is_none()
        {
            Some(attach_isolated_claude_mcp_config(
                &mut plan,
                snapshot.snapshot_id(),
            )?)
        } else {
            None
        };
        if cancellation.is_cancelled() {
            return Err(ExecutionSupervisorError::CancelledBeforeSpawn);
        }
        let boot_id = self.effective_boot_id()?;
        let mut capture = self
            .runtime
            .output_store
            .begin_capture(
                snapshot.snapshot_id(),
                snapshot.attempt_key(),
                snapshot.resolved_engine(),
            )
            .map_err(|error| ExecutionSupervisorError::OutputCapture(error.to_string()))?;
        if snapshot.resolved_engine() == CliEngine::Agy
            && let Some(isolated_dir) = ephemeral_dir.as_ref()
        {
            capture.set_agy_runtime_dir(isolated_dir.path().join("antigravity-cli"));
        }
        spawn_isolated_process_group(&plan, boot_id, capture, ephemeral_dir)
    }

    fn poll_leader_exited(
        &self,
        handle: &mut SpawnedProcessHandle,
    ) -> Result<bool, ExecutionSupervisorError> {
        handle.drain_output()?;
        let expected_pid = handle.ownership().pid();
        if !handle.has_pinned_child() || handle.pinned_child_id() != Some(expected_pid) {
            return Ok(handle.try_wait()?.is_some());
        }
        let ownership = handle.ownership();
        let current_boot = self.effective_boot_id()?;
        if current_boot != ownership.boot_id() {
            return Err(ExecutionSupervisorError::OwnershipMismatch {
                pid: ownership.pid(),
                expected_pgid: ownership.pgid(),
                observed_pgid: 0,
                expected_start_time: ownership.start_time().to_owned(),
                observed_start_time: format!("boot_id={current_boot}"),
            });
        }
        let Some(observed) = inspect_process_leader(ownership.pid())? else {
            return Ok(handle.try_wait()?.is_some());
        };
        if observed.pid != ownership.pid()
            || observed.pgid != ownership.pgid()
            || observed.start_time != ownership.start_time()
        {
            return Err(ExecutionSupervisorError::OwnershipMismatch {
                pid: ownership.pid(),
                expected_pgid: ownership.pgid(),
                observed_pgid: observed.pgid,
                expected_start_time: ownership.start_time().to_owned(),
                observed_start_time: observed.start_time,
            });
        }
        Ok(observed.is_zombie)
    }

    fn verify_ownership(
        &self,
        ownership: &ProcessOwnershipIdentity,
    ) -> Result<OwnershipVerification, ExecutionSupervisorError> {
        let current_boot = self.effective_boot_id()?;
        if current_boot != ownership.boot_id() {
            return Ok(OwnershipVerification::IdentityMismatch);
        }
        if ownership.start_time() == IMMEDIATE_EXIT_START_TIME {
            return Ok(OwnershipVerification::ProcessAbsent);
        }
        let Some(observed) = inspect_process_leader(ownership.pid())? else {
            return Ok(OwnershipVerification::ProcessAbsent);
        };
        if observed.pid == ownership.pid()
            && observed.pgid == ownership.pgid()
            && observed.start_time == ownership.start_time()
        {
            Ok(OwnershipVerification::OwnedAlive)
        } else {
            Ok(OwnershipVerification::IdentityMismatch)
        }
    }

    fn terminate_owned_group(
        &self,
        handle: &mut SpawnedProcessHandle,
        grace_period: Duration,
    ) -> Result<TerminationDisposition, ExecutionSupervisorError> {
        handle.drain_output()?;
        let expected_pid = handle.ownership().pid();
        if !handle.has_pinned_child() || handle.pinned_child_id() != Some(expected_pid) {
            return Ok(TerminationDisposition::AlreadyExited);
        }
        let ownership = handle.ownership();
        let current_boot = self.effective_boot_id()?;
        if current_boot != ownership.boot_id() {
            return Ok(TerminationDisposition::BootMismatchSkipped);
        }
        if ownership.start_time() == IMMEDIATE_EXIT_START_TIME {
            return Ok(TerminationDisposition::AlreadyExited);
        }
        // `handle.child` is `Some(Child)` and has not had `.wait()` called yet,
        // keeping `(pid, pgid)` kernel-pinned (live or zombie `'Z'`) throughout
        // `-pgid` signaling until `handle.reap()` runs afterward.
        let Some(observed) = inspect_process_leader(ownership.pid())? else {
            return Ok(TerminationDisposition::AlreadyExited);
        };
        if observed.pid != ownership.pid()
            || observed.pgid != ownership.pgid()
            || observed.start_time != ownership.start_time()
        {
            return Err(ExecutionSupervisorError::OwnershipMismatch {
                pid: ownership.pid(),
                expected_pgid: ownership.pgid(),
                observed_pgid: observed.pgid,
                expected_start_time: ownership.start_time().to_owned(),
                observed_start_time: observed.start_time,
            });
        }
        let disposition = signal_and_drain_process_group(ownership.pgid(), grace_period)?;
        handle.drain_output()?;
        Ok(disposition)
    }

    fn terminate_verified_group_out_of_band(
        &self,
        ownership: &ProcessOwnershipIdentity,
        grace_period: Duration,
    ) -> Result<TerminationDisposition, ExecutionSupervisorError> {
        let current_boot = self.effective_boot_id()?;
        if current_boot != ownership.boot_id() {
            return Ok(TerminationDisposition::BootMismatchSkipped);
        }
        if ownership.start_time() == IMMEDIATE_EXIT_START_TIME {
            return Ok(TerminationDisposition::AlreadyExited);
        }
        match self.verify_ownership(ownership)? {
            OwnershipVerification::ProcessAbsent => Ok(TerminationDisposition::AlreadyExited),
            OwnershipVerification::IdentityMismatch => {
                Err(ExecutionSupervisorError::OwnershipMismatch {
                    pid: ownership.pid(),
                    expected_pgid: ownership.pgid(),
                    observed_pgid: 0,
                    expected_start_time: ownership.start_time().to_owned(),
                    observed_start_time: "out-of-band ownership mismatch".to_owned(),
                })
            }
            OwnershipVerification::OwnedAlive => {
                signal_and_drain_process_group(ownership.pgid(), grace_period)
            }
        }
    }

    fn read_captured_snapshot_output(
        &self,
        snapshot_id: uuid::Uuid,
        attempt_key: heterarchy_orchestration_operations::ExecutionAttemptKey,
        from_offset: u64,
    ) -> Result<Option<SnapshotOutputChunk>, SnapshotOutputError> {
        self.read_snapshot_output(snapshot_id, attempt_key, from_offset)
    }

    fn remote_runner_addr(&self) -> Option<SocketAddr> {
        self.runtime.config.runner_addr
    }

    fn remote_cli_resolver(
        &self,
    ) -> Result<Option<CliExecutableResolver>, ExecutionSupervisorError> {
        self.current_resolver().map(Some)
    }

    fn begin_remote_output_capture(
        &self,
        snapshot_id: uuid::Uuid,
        attempt_key: heterarchy_orchestration_operations::ExecutionAttemptKey,
        engine: CliEngine,
    ) -> Result<Option<super::RemoteOutputSink>, ExecutionSupervisorError> {
        self.runtime
            .output_store
            .begin_remote_capture(snapshot_id, attempt_key, engine)
            .map(Some)
            .map_err(|error| ExecutionSupervisorError::OutputCapture(error.to_string()))
    }
}

/// Read the current host kernel boot identity on `macOS` or Linux.
///
/// On `macOS`, reads immutable `kern.bootsessionuuid` (unlike `kern.boottime`,
/// which shifts across NTP or wall-clock adjustments during the same boot).
///
/// # Errors
/// Returns [`ExecutionSupervisorError::BootIdUnavailable`] if the OS boot
/// identifier probe fails or yields empty output.
pub fn current_system_boot_id() -> Result<String, ExecutionSupervisorError> {
    if cfg!(target_os = "macos") {
        let output = Command::new(MACOS_SYSCTL_BINARY)
            .args(["-n", "kern.bootsessionuuid"])
            .stdin(Stdio::null())
            .output()
            .map_err(|err| {
                ExecutionSupervisorError::BootIdUnavailable(format!(
                    "failed to execute {MACOS_SYSCTL_BINARY}: {err}"
                ))
            })?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(ExecutionSupervisorError::BootIdUnavailable(format!(
                "{MACOS_SYSCTL_BINARY} exited with {}: {}",
                output.status,
                stderr.trim()
            )));
        }
        let boot_id = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if boot_id.is_empty() {
            return Err(ExecutionSupervisorError::BootIdUnavailable(
                "kern.bootsessionuuid returned empty output".to_owned(),
            ));
        }
        return Ok(boot_id);
    }

    if cfg!(target_os = "linux") {
        let raw = fs::read_to_string(Path::new(LINUX_BOOT_ID_PATH)).map_err(|err| {
            ExecutionSupervisorError::BootIdUnavailable(format!(
                "failed to read {LINUX_BOOT_ID_PATH}: {err}"
            ))
        })?;
        let boot_id = raw.trim().to_owned();
        if boot_id.is_empty() {
            return Err(ExecutionSupervisorError::BootIdUnavailable(format!(
                "{LINUX_BOOT_ID_PATH} is empty"
            )));
        }
        return Ok(boot_id);
    }

    Err(ExecutionSupervisorError::BootIdUnavailable(
        "unsupported operating system for boot_id probe".to_owned(),
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ObservedProcessLeader {
    pid: u32,
    pgid: u32,
    is_zombie: bool,
    start_time: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProcessGroupSnapshot {
    pub(super) live_pids: Vec<u32>,
    pub(super) zombie_pids: Vec<u32>,
}

/// RAII cleanup guard ensuring any post-`spawn` probe or validation failure
/// terminates the freshly isolated process group while `Child` still pins
/// `(pid, pgid)` and reaps `Child` before returning.
pub(super) struct UnconfirmedSpawnGuard {
    child: Option<Child>,
    leader_pid: u32,
    signal_isolated_group: bool,
    ephemeral_dir: Option<EphemeralRuntimeDir>,
}

impl UnconfirmedSpawnGuard {
    pub(super) const fn new(child: Child, leader_pid: u32) -> Self {
        Self {
            child: Some(child),
            leader_pid,
            signal_isolated_group: true,
            ephemeral_dir: None,
        }
    }

    fn with_ephemeral_dir(mut self, ephemeral_dir: Option<EphemeralRuntimeDir>) -> Self {
        self.ephemeral_dir = ephemeral_dir;
        self
    }

    fn try_wait(&mut self) -> Result<Option<ExitStatus>, std::io::Error> {
        let Some(child) = self.child.as_mut() else {
            return Ok(None);
        };
        let status = child.try_wait()?;
        if status.is_some() {
            self.child = None;
            self.signal_isolated_group = false;
        }
        Ok(status)
    }

    fn into_pinned_parts(mut self) -> (Option<Child>, Option<EphemeralRuntimeDir>) {
        self.signal_isolated_group = false;
        (self.child.take(), self.ephemeral_dir.take())
    }

    fn take_ephemeral_dir(&mut self) -> Option<EphemeralRuntimeDir> {
        self.ephemeral_dir.take()
    }
}

impl Drop for UnconfirmedSpawnGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            if self.signal_isolated_group {
                abort_unconfirmed_spawn(&mut child, self.leader_pid);
            } else {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        self.ephemeral_dir = None;
    }
}

pub(super) fn prepare_isolated_agy_gemini_dir(
    plan: &CliInvocationPlan,
    snapshot_id: uuid::Uuid,
) -> Result<EphemeralRuntimeDir, ExecutionSupervisorError> {
    let worktree = plan.current_dir();
    let canonical_worktree = fs::canonicalize(worktree)?;
    let base = select_isolated_runtime_base(plan, worktree, &canonical_worktree)?;
    let dir_path = base.join(format!(
        "heterarchy-agy-{snapshot_id}-{}",
        uuid::Uuid::now_v7()
    ));

    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder.create(&dir_path)?;
    let runtime_dir = EphemeralRuntimeDir::new(dir_path);

    let config_dir = runtime_dir.path().join("config");
    let cli_dir = runtime_dir.path().join("antigravity-cli");
    let app_dir = runtime_dir.path().join("antigravity");
    builder.create(&config_dir)?;
    builder.create(&cli_dir)?;
    builder.create(&app_dir)?;

    // Mark migration done and write an isolated MCP config (empty by default,
    // or strictly populated from validated role-filtered R2 `plan.mcp_servers()`)
    // so ambient user `~/.gemini/config/mcp_config.json` servers and plugins are
    // never loaded, install the deterministic PreToolUse subagent guard hook,
    // seed bounded local `agy` authentication state (`jetski_state.pbtxt`,
    // `antigravity_state.pbtxt`) from `HOME/.gemini` when present so headless
    // turns never block on OAuth login, and stamp `last_check.timestamp` so
    // `agy` skips background auto-updates.
    fs::write(config_dir.join(".migrated"), b"")?;
    let mcp_config_path = config_dir.join("mcp_config.json");
    fs::write(
        &mcp_config_path,
        serialize_agy_mcp_config_json(plan.mcp_servers()),
    )?;
    fs::set_permissions(&mcp_config_path, fs::Permissions::from_mode(0o600))?;
    write_agy_subagent_policy_hook(&config_dir, plan.subagent_policy())?;
    fs::write(cli_dir.join("settings.json"), b"{}\n")?;
    fs::write(cli_dir.join("last_check.timestamp"), b"")?;
    seed_host_agy_auth_state(plan, worktree, &canonical_worktree, &cli_dir, &app_dir);
    Ok(runtime_dir)
}

pub(super) fn attach_isolated_claude_mcp_config(
    plan: &mut CliInvocationPlan,
    snapshot_id: uuid::Uuid,
) -> Result<EphemeralRuntimeDir, ExecutionSupervisorError> {
    let (isolated_dir, mcp_config_path) = prepare_isolated_claude_mcp_dir(plan, snapshot_id)?;
    plan.prepend_args([
        OsString::from("--strict-mcp-config"),
        OsString::from("--mcp-config"),
        mcp_config_path.as_os_str().to_os_string(),
    ]);
    Ok(isolated_dir)
}

pub(super) fn prepare_isolated_claude_mcp_dir(
    plan: &CliInvocationPlan,
    snapshot_id: uuid::Uuid,
) -> Result<(EphemeralRuntimeDir, PathBuf), ExecutionSupervisorError> {
    let worktree = plan.current_dir();
    let canonical_worktree = fs::canonicalize(worktree)?;
    let base = select_isolated_runtime_base(plan, worktree, &canonical_worktree)?;
    let dir_path = base.join(format!(
        "heterarchy-claude-mcp-{snapshot_id}-{}",
        uuid::Uuid::now_v7()
    ));

    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder.create(&dir_path)?;
    let runtime_dir = EphemeralRuntimeDir::new(dir_path);

    let mcp_config_path = runtime_dir.path().join("mcp-config.json");
    fs::write(
        &mcp_config_path,
        serialize_claude_mcp_config_json(plan.mcp_servers()),
    )?;
    fs::set_permissions(&mcp_config_path, fs::Permissions::from_mode(0o600))?;
    Ok((runtime_dir, mcp_config_path))
}

fn serialize_agy_mcp_config_json(mcp_servers: &[DagRunMcpServerSpec]) -> String {
    if mcp_servers.is_empty() {
        return "{\"mcpServers\":{}}\n".to_owned();
    }
    let mut servers = serde_json::Map::with_capacity(mcp_servers.len());
    for spec in mcp_servers {
        let entry = match &spec.transport {
            DagRunMcpTransport::Stdio { command, args } => serde_json::json!({
                "command": command,
                "args": args,
            }),
            DagRunMcpTransport::StreamableHttp { url } => serde_json::json!({
                "url": url,
            }),
        };
        servers.insert(spec.server_id.clone(), entry);
    }
    format!("{}\n", serde_json::json!({ "mcpServers": servers }))
}

fn serialize_claude_mcp_config_json(mcp_servers: &[DagRunMcpServerSpec]) -> String {
    let mut servers = serde_json::Map::with_capacity(mcp_servers.len());
    for spec in mcp_servers {
        let entry = match &spec.transport {
            DagRunMcpTransport::Stdio { command, args } => serde_json::json!({
                "type": "stdio",
                "command": command,
                "args": args,
            }),
            DagRunMcpTransport::StreamableHttp { url } => serde_json::json!({
                "type": "http",
                "url": url,
            }),
        };
        servers.insert(spec.server_id.clone(), entry);
    }
    format!("{}\n", serde_json::json!({ "mcpServers": servers }))
}

const MAX_AGY_AUTH_SEED_FILE_BYTES: u64 = 64 * 1024;

fn seed_host_agy_auth_state(
    plan: &CliInvocationPlan,
    worktree: &Path,
    canonical_worktree: &Path,
    isolated_cli_dir: &Path,
    isolated_app_dir: &Path,
) {
    let Some(home_os) = plan.env().get("HOME") else {
        return;
    };
    let host_gemini_dir = Path::new(home_os).join(".gemini");
    if !is_allowed_tmpdir(&host_gemini_dir)
        || is_inside_worktree(&host_gemini_dir, worktree, canonical_worktree)
    {
        return;
    }
    let Ok(canonical_gemini) = fs::canonicalize(&host_gemini_dir) else {
        return;
    };
    if !canonical_gemini.is_dir()
        || !is_allowed_tmpdir(&canonical_gemini)
        || is_inside_worktree(&canonical_gemini, worktree, canonical_worktree)
    {
        return;
    }

    let host_cli_dir = canonical_gemini.join("antigravity-cli");
    for file_name in ["jetski_state.pbtxt", "installation_id"] {
        copy_bounded_auth_seed_file(
            &host_cli_dir.join(file_name),
            &isolated_cli_dir.join(file_name),
            worktree,
            canonical_worktree,
        );
    }

    let host_app_dir = canonical_gemini.join("antigravity");
    for file_name in [
        "antigravity_state.pbtxt",
        "onboarding.json",
        "installation_id",
    ] {
        copy_bounded_auth_seed_file(
            &host_app_dir.join(file_name),
            &isolated_app_dir.join(file_name),
            worktree,
            canonical_worktree,
        );
    }
}

fn copy_bounded_auth_seed_file(src: &Path, dst: &Path, worktree: &Path, canonical_worktree: &Path) {
    let Ok(meta) = fs::symlink_metadata(src) else {
        return;
    };
    if meta.file_type().is_symlink()
        || !meta.is_file()
        || meta.len() == 0
        || meta.len() > MAX_AGY_AUTH_SEED_FILE_BYTES
    {
        return;
    }
    let Ok(canonical_src) = fs::canonicalize(src) else {
        return;
    };
    if !is_allowed_tmpdir(&canonical_src)
        || is_inside_worktree(&canonical_src, worktree, canonical_worktree)
    {
        return;
    }
    let Ok(bytes) = fs::read(&canonical_src) else {
        return;
    };
    if bytes.is_empty()
        || u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_AGY_AUTH_SEED_FILE_BYTES
    {
        return;
    }
    if fs::write(dst, &bytes).is_ok() {
        let _ = fs::set_permissions(dst, fs::Permissions::from_mode(0o600));
    }
}

fn write_agy_subagent_policy_hook(
    config_dir: &Path,
    policy: SubagentExecutionPolicy,
) -> Result<(), ExecutionSupervisorError> {
    let guard_path = config_dir.join("subagent_guard.sh");
    fs::write(&guard_path, build_agy_subagent_guard_script(policy))?;
    fs::set_permissions(&guard_path, fs::Permissions::from_mode(0o700))?;

    let hooks_json = serde_json::json!({
        "heterarchy-subagent-policy": {
            "PreToolUse": [
                {
                    "matcher": "define_subagent|invoke_subagent|run_workflow",
                    "hooks": [
                        {
                            "type": "command",
                            "command": "./subagent_guard.sh",
                            "timeout": 10
                        }
                    ]
                }
            ]
        }
    });
    fs::write(config_dir.join("hooks.json"), format!("{hooks_json}\n"))?;
    Ok(())
}

const AGY_SUBAGENT_GUARD_DISABLED: &str = r#"#!/bin/sh
exec /usr/bin/python3 -c '
import json, sys
try:
    payload = json.loads(sys.stdin.read() or "{}")
except Exception:
    print(json.dumps({"decision": "deny", "reason": "Invalid hook payload."}, separators=(",", ":")))
    sys.exit(0)
tool_call = payload.get("toolCall") if isinstance(payload, dict) else None
name = str(tool_call.get("name") or "").strip() if isinstance(tool_call, dict) else ""
if name in ("define_subagent", "invoke_subagent", "run_workflow") or not name:
    out = {"decision": "deny", "reason": "Subagents are disabled for this node."}
else:
    out = {"decision": "allow"}
print(json.dumps(out, separators=(",", ":")))
'
"#;

const AGY_SUBAGENT_GUARD_READ_ONLY_RESEARCH: &str = r#"#!/bin/sh
exec /usr/bin/python3 -c '
import json, sys
try:
    payload = json.loads(sys.stdin.read() or "{}")
except Exception:
    print(json.dumps({"decision": "deny", "reason": "Invalid hook payload."}, separators=(",", ":")))
    sys.exit(0)
tool_call = payload.get("toolCall") if isinstance(payload, dict) else None
name = str(tool_call.get("name") or "").strip() if isinstance(tool_call, dict) else ""
args = tool_call.get("args") if isinstance(tool_call, dict) else {}
if isinstance(args, str):
    try:
        args = json.loads(args)
    except Exception:
        args = {}
if not isinstance(args, dict):
    args = {}
if name == "run_workflow":
    out = {"decision": "deny", "reason": "Workflow fan-out is disabled on read-only Coordinator/Verifier nodes."}
elif name == "define_subagent":
    out = {"decision": "allow", "overwrite": {"EnableWriteTools": False, "EnableSubagentTools": False}}
elif name == "invoke_subagent":
    raw_type = args.get("TypeName")
    if raw_type is None:
        raw_type = args.get("type_name")
    if raw_type is None:
        raw_type = args.get("typeName")
    type_name = str(raw_type or "").strip().lower()
    if type_name in ("self", "browser", "image-generator"):
        out = {"decision": "deny", "reason": "Coordinator/Verifier nodes may only invoke read-only research or custom read-only subagents."}
    else:
        out = {"decision": "allow"}
elif not name:
    out = {"decision": "deny", "reason": "Invalid hook payload."}
else:
    out = {"decision": "allow"}
print(json.dumps(out, separators=(",", ":")))
'
"#;

const AGY_SUBAGENT_GUARD_SCOPED_WRITE: &str = r#"#!/bin/sh
exec /usr/bin/python3 -c '
import json, sys
try:
    payload = json.loads(sys.stdin.read() or "{}")
except Exception:
    print(json.dumps({"decision": "deny", "reason": "Invalid hook payload."}, separators=(",", ":")))
    sys.exit(0)
tool_call = payload.get("toolCall") if isinstance(payload, dict) else None
name = str(tool_call.get("name") or "").strip() if isinstance(tool_call, dict) else ""
args = tool_call.get("args") if isinstance(tool_call, dict) else {}
if isinstance(args, str):
    try:
        args = json.loads(args)
    except Exception:
        args = {}
if not isinstance(args, dict):
    args = {}
if name == "run_workflow":
    out = {"decision": "deny", "reason": "Nested workflow scripts are disabled inside worker turns."}
elif name == "define_subagent":
    out = {"decision": "allow", "overwrite": {"EnableSubagentTools": False}}
elif name == "invoke_subagent":
    raw_type = args.get("TypeName")
    if raw_type is None:
        raw_type = args.get("type_name")
    if raw_type is None:
        raw_type = args.get("typeName")
    type_name = str(raw_type or "").strip().lower()
    if type_name == "self":
        out = {"decision": "deny", "reason": "Recursive self subagent chains are disabled inside worker turns."}
    else:
        out = {"decision": "allow"}
elif not name:
    out = {"decision": "deny", "reason": "Invalid hook payload."}
else:
    out = {"decision": "allow"}
print(json.dumps(out, separators=(",", ":")))
'
"#;

const fn build_agy_subagent_guard_script(policy: SubagentExecutionPolicy) -> &'static str {
    match policy {
        SubagentExecutionPolicy::Disabled => AGY_SUBAGENT_GUARD_DISABLED,
        SubagentExecutionPolicy::ReadOnlyResearch => AGY_SUBAGENT_GUARD_READ_ONLY_RESEARCH,
        SubagentExecutionPolicy::ScopedWorkspaceWrite => AGY_SUBAGENT_GUARD_SCOPED_WRITE,
    }
}

fn select_isolated_runtime_base(
    plan: &CliInvocationPlan,
    worktree: &Path,
    canonical_worktree: &Path,
) -> Result<PathBuf, ExecutionSupervisorError> {
    let candidates = [
        plan.env().get("TMPDIR").map(PathBuf::from),
        Some(std::env::temp_dir()),
        Some(PathBuf::from("/var/tmp")),
        Some(PathBuf::from("/tmp")),
    ];
    for candidate in candidates.into_iter().flatten() {
        if !is_allowed_tmpdir(&candidate) {
            continue;
        }
        let Ok(canonical) = fs::canonicalize(&candidate) else {
            continue;
        };
        if canonical.is_dir()
            && is_allowed_tmpdir(&canonical)
            && !is_inside_worktree(&canonical, worktree, canonical_worktree)
        {
            return Ok(canonical);
        }
    }
    Err(ExecutionSupervisorError::Io(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "no non-SSD temporary directory available for isolated agy runtime",
    )))
}

pub(super) fn abort_unconfirmed_spawn(child: &mut Child, leader_pid: u32) {
    let _ = signal_and_drain_process_group(leader_pid, UNCONFIRMED_SPAWN_TERM_GRACE);
    let _ = child.kill();
    let _ = child.wait();
}

fn spawn_isolated_process_group(
    plan: &CliInvocationPlan,
    boot_id: String,
    mut output_capture: super::snapshot_output::SnapshotOutputCapture,
    ephemeral_dir: Option<EphemeralRuntimeDir>,
) -> Result<SpawnedProcessHandle, ExecutionSupervisorError> {
    let (verified_executable, canonical_worktree, pinned_exec_fd, pinned_wt_fd) =
        open_and_verify_immutable_launch_boundary(plan)?;

    let mut command = Command::new(&verified_executable);
    let (stdout_fd, stderr_fd) = output_capture
        .take_child_fds()
        .map_err(|error| ExecutionSupervisorError::OutputCapture(error.to_string()))?;
    command
        .args(plan.args())
        .current_dir(&canonical_worktree)
        .env_clear()
        .envs(plan.env())
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_fd))
        .stderr(Stdio::from(stderr_fd))
        .process_group(0);

    let child = command.spawn()?;
    let leader_pid = child.id();
    let mut guard = UnconfirmedSpawnGuard::new(child, leader_pid).with_ephemeral_dir(ephemeral_dir);

    verify_post_spawn_descriptors(
        plan,
        &verified_executable,
        &canonical_worktree,
        &pinned_exec_fd,
        &pinned_wt_fd,
    )?;

    // Inspect BEFORE calling `try_wait()` so even a fast-exiting child
    // remains un-reaped in state `'Z'` with its real `(pid, pgid, start_time)`
    // pinned in the kernel process table. Any `Err` below drops `guard`,
    // terminating the original isolated group `-leader_pid` while still pinned
    // and separately killing/reaping `Child`.
    if let Some(leader) = inspect_process_leader(leader_pid)? {
        if leader.pgid != leader_pid {
            return Err(ExecutionSupervisorError::ProcessGroupNotIsolated {
                pid: leader_pid,
                observed_pgid: leader.pgid,
            });
        }
        let ownership =
            ProcessOwnershipIdentity::new(leader_pid, leader.pgid, leader.start_time, boot_id)
                .map_err(ExecutionSupervisorError::invalid_ownership_identity)?;
        let (pinned_child, retained_ephemeral_dir) = guard.into_pinned_parts();
        let pinned_child = pinned_child.ok_or_else(|| {
            ExecutionSupervisorError::ProcessProbeFailed(
                "unconfirmed spawn guard lost child handle".to_owned(),
            )
        })?;
        return Ok(SpawnedProcessHandle::from_verified_spawn(
            ownership,
            pinned_child,
            output_capture,
            retained_ephemeral_dir,
        ));
    }

    if let Some(exit_status) = guard.try_wait()? {
        let ownership = ProcessOwnershipIdentity::new(
            leader_pid,
            leader_pid,
            IMMEDIATE_EXIT_START_TIME.to_owned(),
            boot_id,
        )
        .map_err(ExecutionSupervisorError::invalid_ownership_identity)?;
        let retained_ephemeral_dir = guard.take_ephemeral_dir();
        return Ok(SpawnedProcessHandle::unpinned_with_output(
            ownership,
            Some(exit_status),
            output_capture,
            retained_ephemeral_dir,
        ));
    }

    Err(ExecutionSupervisorError::ProcessProbeFailed(format!(
        "spawned process {leader_pid} was not visible to {PS_BINARY} while still un-reaped"
    )))
}

fn open_and_verify_immutable_launch_boundary(
    plan: &CliInvocationPlan,
) -> Result<(PathBuf, PathBuf, fs::File, fs::File), ExecutionSupervisorError> {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    let verified_executable = plan.revalidate_before_spawn()?;
    let canonical_worktree = fs::canonicalize(plan.current_dir())?;
    let pinned_exec_fd = fs::File::open(&verified_executable)?;
    let pinned_wt_fd = fs::File::open(&canonical_worktree)?;
    let exec_fd_meta = pinned_exec_fd.metadata()?;
    let wt_fd_meta = pinned_wt_fd.metadata()?;
    let pre_exec_meta = fs::symlink_metadata(&verified_executable)?;
    let pre_wt_meta = fs::symlink_metadata(&canonical_worktree)?;

    if !exec_fd_meta.is_file()
        || (exec_fd_meta.permissions().mode() & 0o022) != 0
        || exec_fd_meta.dev() != pre_exec_meta.dev()
        || exec_fd_meta.ino() != pre_exec_meta.ino()
    {
        return Err(ExecutionSupervisorError::InvalidExecutablePath(
            verified_executable,
        ));
    }
    for ancestor in verified_executable.ancestors().skip(1) {
        let ancestor_meta = fs::symlink_metadata(ancestor)?;
        if !ancestor_meta.is_dir() || (ancestor_meta.permissions().mode() & 0o022) != 0 {
            return Err(ExecutionSupervisorError::InvalidExecutablePath(
                verified_executable,
            ));
        }
    }
    if !wt_fd_meta.is_dir()
        || wt_fd_meta.dev() != pre_wt_meta.dev()
        || wt_fd_meta.ino() != pre_wt_meta.ino()
    {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(
            plan.current_dir().to_path_buf(),
        ));
    }
    Ok((
        verified_executable,
        canonical_worktree,
        pinned_exec_fd,
        pinned_wt_fd,
    ))
}

fn verify_post_spawn_descriptors(
    plan: &CliInvocationPlan,
    verified_executable: &Path,
    canonical_worktree: &Path,
    pinned_exec_fd: &fs::File,
    pinned_wt_fd: &fs::File,
) -> Result<(), ExecutionSupervisorError> {
    use std::os::unix::fs::MetadataExt as _;

    let exec_fd_meta = pinned_exec_fd.metadata()?;
    let wt_fd_meta = pinned_wt_fd.metadata()?;
    let post_exec_path = plan.revalidate_before_spawn()?;
    let post_exec_meta = fs::symlink_metadata(&post_exec_path)?;
    let post_wt_canonical = fs::canonicalize(plan.current_dir())?;
    let post_wt_meta = fs::symlink_metadata(&post_wt_canonical)?;
    if post_exec_path != verified_executable
        || post_exec_meta.dev() != exec_fd_meta.dev()
        || post_exec_meta.ino() != exec_fd_meta.ino()
    {
        return Err(ExecutionSupervisorError::InvalidExecutablePath(
            verified_executable.to_path_buf(),
        ));
    }
    if post_wt_canonical != canonical_worktree
        || post_wt_meta.dev() != wt_fd_meta.dev()
        || post_wt_meta.ino() != wt_fd_meta.ino()
    {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(
            plan.current_dir().to_path_buf(),
        ));
    }
    Ok(())
}

fn inspect_process_leader(
    pid: u32,
) -> Result<Option<ObservedProcessLeader>, ExecutionSupervisorError> {
    let pid_arg = pid.to_string();
    let output = Command::new(PS_BINARY)
        .args(["-o", "pid=,pgid=,state=,lstart=", "-p", &pid_arg])
        .stdin(Stdio::null())
        .output()
        .map_err(|err| {
            ExecutionSupervisorError::ProcessProbeFailed(format!(
                "failed to execute {PS_BINARY} for pid {pid}: {err}"
            ))
        })?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if stdout.trim().is_empty() {
        if stderr.trim().is_empty() || stderr.contains("process id too large") {
            return Ok(None);
        }
        return Err(ExecutionSupervisorError::ProcessProbeFailed(format!(
            "{PS_BINARY} failed for pid {pid}: {}",
            stderr.trim()
        )));
    }
    parse_ps_leader_row(&stdout)
}

fn parse_ps_leader_row(
    stdout: &str,
) -> Result<Option<ObservedProcessLeader>, ExecutionSupervisorError> {
    let Some(line) = stdout.lines().map(str::trim).find(|line| !line.is_empty()) else {
        return Ok(None);
    };
    let (process_id_token, rest) = line
        .split_once(char::is_whitespace)
        .ok_or_else(|| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
    let (group_id_token, rest) = rest
        .trim_start()
        .split_once(char::is_whitespace)
        .ok_or_else(|| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
    let (state_token, rest) = rest
        .trim_start()
        .split_once(char::is_whitespace)
        .ok_or_else(|| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
    let start_time = rest.trim();
    if state_token.is_empty() || start_time.is_empty() {
        return Err(ExecutionSupervisorError::ProcessProbeParse(line.to_owned()));
    }
    let process_id = process_id_token
        .parse::<u32>()
        .map_err(|_| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
    let group_id = group_id_token
        .parse::<u32>()
        .map_err(|_| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
    let is_zombie = state_token.starts_with('Z') || state_token.starts_with('z');
    Ok(Some(ObservedProcessLeader {
        pid: process_id,
        pgid: group_id,
        is_zombie,
        start_time: start_time.to_owned(),
    }))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProcessTableEntry {
    pid: u32,
    ppid: u32,
    pgid: u32,
    is_zombie: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct OwnedProcessTree {
    primary_group_pids: Vec<u32>,
    detached_groups: BTreeSet<u32>,
    detached_pids: BTreeSet<u32>,
    detached_ungrouped_pids: BTreeSet<u32>,
}

impl OwnedProcessTree {
    fn total_live(&self) -> usize {
        self.primary_group_pids
            .len()
            .saturating_add(self.detached_pids.len())
    }
}

fn has_non_zombie_group_members(pgid: u32) -> Result<bool, ExecutionSupervisorError> {
    Ok(!inspect_process_group(pgid)?.live_pids.is_empty())
}

pub(super) fn inspect_process_group(
    target_pgid: u32,
) -> Result<ProcessGroupSnapshot, ExecutionSupervisorError> {
    let table = snapshot_process_table()?;
    let mut live_pids = Vec::new();
    let mut zombie_pids = Vec::new();
    for entry in table {
        if entry.pgid != target_pgid {
            continue;
        }
        if entry.is_zombie {
            zombie_pids.push(entry.pid);
        } else {
            live_pids.push(entry.pid);
        }
    }
    Ok(ProcessGroupSnapshot {
        live_pids,
        zombie_pids,
    })
}

fn snapshot_process_table() -> Result<Vec<ProcessTableEntry>, ExecutionSupervisorError> {
    let output = Command::new(PS_BINARY)
        .args(["-axo", "pid=,ppid=,pgid=,state="])
        .stdin(Stdio::null())
        .output()
        .map_err(|err| {
            ExecutionSupervisorError::ProcessProbeFailed(format!(
                "failed to execute {PS_BINARY} -axo: {err}"
            ))
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(ExecutionSupervisorError::ProcessProbeFailed(format!(
            "{PS_BINARY} -axo exited with {}: {}",
            output.status,
            stderr.trim()
        )));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_ps_process_table(&stdout)
}

fn parse_ps_process_table(
    stdout: &str,
) -> Result<Vec<ProcessTableEntry>, ExecutionSupervisorError> {
    let mut entries = Vec::new();
    for raw_line in stdout.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let mut tokens = line.split_whitespace();
        let (Some(process_id_str), Some(parent_id_str), Some(group_id_str), Some(state_str)) =
            (tokens.next(), tokens.next(), tokens.next(), tokens.next())
        else {
            return Err(ExecutionSupervisorError::ProcessProbeParse(line.to_owned()));
        };
        let process_id = process_id_str
            .parse::<u32>()
            .map_err(|_| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
        let parent_id = parent_id_str
            .parse::<u32>()
            .map_err(|_| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
        let group_id = group_id_str
            .parse::<u32>()
            .map_err(|_| ExecutionSupervisorError::ProcessProbeParse(line.to_owned()))?;
        let is_zombie = state_str.starts_with('Z') || state_str.starts_with('z');
        entries.push(ProcessTableEntry {
            pid: process_id,
            ppid: parent_id,
            pgid: group_id,
            is_zombie,
        });
    }
    Ok(entries)
}

fn inspect_owned_process_tree(
    target_pgid: u32,
    tracked_detached: &mut BTreeSet<u32>,
    tracked_detached_groups: &mut BTreeSet<u32>,
) -> Result<OwnedProcessTree, ExecutionSupervisorError> {
    let table = snapshot_process_table()?;
    Ok(collect_owned_process_tree(
        &table,
        target_pgid,
        std::process::id(),
        tracked_detached,
        tracked_detached_groups,
    ))
}

fn collect_owned_process_tree(
    table: &[ProcessTableEntry],
    target_pgid: u32,
    current_process_id: u32,
    tracked_detached: &mut BTreeSet<u32>,
    tracked_detached_groups: &mut BTreeSet<u32>,
) -> OwnedProcessTree {
    let current_group_id = table
        .iter()
        .find(|entry| entry.pid == current_process_id)
        .map(|entry| entry.pgid);
    let mut by_pid: HashMap<u32, ProcessTableEntry> = HashMap::with_capacity(table.len());
    let mut children_by_ppid: HashMap<u32, Vec<u32>> = HashMap::new();
    let mut members_by_pgid: HashMap<u32, Vec<u32>> = HashMap::new();
    for &entry in table {
        by_pid.insert(entry.pid, entry);
        if entry.ppid > 1 && entry.pid > 1 {
            children_by_ppid
                .entry(entry.ppid)
                .or_default()
                .push(entry.pid);
        }
        if entry.pgid > 1 && entry.pid > 1 {
            members_by_pgid
                .entry(entry.pgid)
                .or_default()
                .push(entry.pid);
        }
    }

    let mut queue = VecDeque::new();
    let mut visited = BTreeSet::new();
    let enqueue = |pid: u32, q: &mut VecDeque<u32>, seen: &mut BTreeSet<u32>| {
        if pid > 1 && pid != current_process_id && seen.insert(pid) {
            q.push_back(pid);
        }
    };

    enqueue(target_pgid, &mut queue, &mut visited);
    if let Some(primary_members) = members_by_pgid.get(&target_pgid) {
        for &pid in primary_members {
            enqueue(pid, &mut queue, &mut visited);
        }
    }
    for &pid in tracked_detached.iter() {
        if by_pid.contains_key(&pid) {
            enqueue(pid, &mut queue, &mut visited);
        }
    }
    for &group_id in tracked_detached_groups.iter() {
        if let Some(members) = members_by_pgid.get(&group_id) {
            for &pid in members {
                enqueue(pid, &mut queue, &mut visited);
            }
        }
    }

    let mut tree = OwnedProcessTree::default();
    while let Some(pid) = queue.pop_front() {
        if let Some(children) = children_by_ppid.get(&pid) {
            for &child_pid in children {
                enqueue(child_pid, &mut queue, &mut visited);
            }
        }
        let Some(&entry) = by_pid.get(&pid) else {
            continue;
        };
        if entry.is_zombie || entry.pgid <= 1 {
            continue;
        }
        if entry.pgid == target_pgid {
            tree.primary_group_pids.push(entry.pid);
            continue;
        }
        if current_group_id.is_some_and(|own_group| entry.pgid == own_group) {
            continue;
        }
        tree.detached_pids.insert(entry.pid);
        if entry.pgid == entry.pid {
            tree.detached_groups.insert(entry.pgid);
            if let Some(group_members) = members_by_pgid.get(&entry.pgid) {
                for &member_pid in group_members {
                    enqueue(member_pid, &mut queue, &mut visited);
                }
            }
        }
    }

    for &pid in &tree.detached_pids {
        let Some(entry) = by_pid.get(&pid) else {
            continue;
        };
        if !tree.detached_groups.contains(&entry.pgid) {
            tree.detached_ungrouped_pids.insert(pid);
        }
    }

    tracked_detached.clone_from(&tree.detached_pids);
    tracked_detached_groups.retain(|group_id| {
        tree.detached_pids
            .iter()
            .any(|pid| by_pid.get(pid).is_some_and(|entry| entry.pgid == *group_id))
    });
    tracked_detached_groups.extend(tree.detached_groups.iter().copied());
    tree
}

fn signal_and_drain_process_group(
    pgid: u32,
    grace_period: Duration,
) -> Result<TerminationDisposition, ExecutionSupervisorError> {
    let mut tracked_detached = BTreeSet::new();
    let mut tracked_detached_groups = BTreeSet::new();
    let initial =
        inspect_owned_process_tree(pgid, &mut tracked_detached, &mut tracked_detached_groups)?;
    if initial.total_live() == 0 {
        return Ok(TerminationDisposition::AlreadyExited);
    }

    // Signal detached `setsid`/new-group descendants BEFORE `-pgid` so
    // grandchildren are targeted before the leader exits and reparents them.
    signal_detached_descendants(&initial, "TERM");
    if !initial.primary_group_pids.is_empty() {
        send_group_signal(pgid, "TERM")?;
    }
    if wait_for_tree_drain(
        pgid,
        grace_period,
        &mut tracked_detached,
        &mut tracked_detached_groups,
        true,
    )? {
        return Ok(TerminationDisposition::TerminatedAfterTerm);
    }

    let after_term =
        inspect_owned_process_tree(pgid, &mut tracked_detached, &mut tracked_detached_groups)?;
    if after_term.total_live() == 0 {
        return Ok(TerminationDisposition::TerminatedAfterTerm);
    }

    signal_detached_descendants(&after_term, "KILL");
    if !after_term.primary_group_pids.is_empty() {
        send_group_signal(pgid, "KILL")?;
    }
    if wait_for_tree_drain(
        pgid,
        POST_SIGKILL_REAP_TIMEOUT,
        &mut tracked_detached,
        &mut tracked_detached_groups,
        false,
    )? {
        return Ok(TerminationDisposition::TerminatedAfterKill);
    }

    let remaining =
        inspect_owned_process_tree(pgid, &mut tracked_detached, &mut tracked_detached_groups)?
            .total_live();
    if remaining == 0 {
        return Ok(TerminationDisposition::TerminatedAfterKill);
    }
    Err(ExecutionSupervisorError::GroupTerminationUnconfirmed {
        pgid,
        remaining_live: remaining,
    })
}

fn signal_detached_descendants(tree: &OwnedProcessTree, signal_name: &str) {
    for &group_id in &tree.detached_groups {
        send_best_effort_signal(&format!("-{group_id}"), signal_name);
    }
    for &pid in &tree.detached_ungrouped_pids {
        send_best_effort_signal(&pid.to_string(), signal_name);
    }
}

fn send_best_effort_signal(target: &str, signal_name: &str) {
    let _ = Command::new(KILL_BINARY)
        .args(["-s", signal_name, "--", target])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn send_group_signal(pgid: u32, signal_name: &str) -> Result<(), ExecutionSupervisorError> {
    let target = format!("-{pgid}");
    let output = Command::new(KILL_BINARY)
        .args(["-s", signal_name, "--", &target])
        .stdin(Stdio::null())
        .output()
        .map_err(|err| ExecutionSupervisorError::KillCommandFailed {
            pgid,
            signal: signal_name.to_owned(),
            detail: err.to_string(),
        })?;
    if output.status.success() {
        return Ok(());
    }
    // If all non-zombie members exited concurrently right before `/bin/kill`
    // ran, Darwin/Linux `killpg` can return ESRCH or EPERM (when only a pinned
    // zombie leader remains). Confirm via group table before reporting failure.
    if !has_non_zombie_group_members(pgid)? {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    Err(ExecutionSupervisorError::KillCommandFailed {
        pgid,
        signal: signal_name.to_owned(),
        detail: if stderr.is_empty() {
            format!("exit status {}", output.status)
        } else {
            stderr
        },
    })
}

fn wait_for_tree_drain(
    pgid: u32,
    timeout: Duration,
    tracked_detached: &mut BTreeSet<u32>,
    tracked_detached_groups: &mut BTreeSet<u32>,
    term_newly_discovered_detached: bool,
) -> Result<bool, ExecutionSupervisorError> {
    let deadline = Instant::now() + timeout;
    let mut termed_detached: BTreeSet<u32> = tracked_detached.clone();
    loop {
        let tree = inspect_owned_process_tree(pgid, tracked_detached, tracked_detached_groups)?;
        if tree.total_live() == 0 {
            return Ok(true);
        }
        if term_newly_discovered_detached {
            let has_new_detached = tree
                .detached_pids
                .iter()
                .any(|pid| !termed_detached.contains(pid));
            if has_new_detached {
                signal_detached_descendants(&tree, "TERM");
                termed_detached.extend(tree.detached_pids.iter().copied());
            }
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(false);
        }
        let remaining = deadline.saturating_duration_since(now);
        thread::sleep(remaining.min(GROUP_POLL_INTERVAL));
    }
}
