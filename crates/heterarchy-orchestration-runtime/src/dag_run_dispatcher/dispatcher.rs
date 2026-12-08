mod guards;
mod prompt;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use forge_domain::{ActivityId, AgentAssignmentId, WorkspaceId};
use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ClaimDagRunTurnCommand,
    CompleteDagRunTurnCommand, DagRunClaimedTurnBatch, DagRunError, DagRunEventRecord,
    DagRunMemberRecord, DagRunMemberState, DagRunRoleKind, DagRunTurnFailureDisposition,
    DagRunTurnOutput, DagRunWorkspaceMode, ExecutionAttemptKey, ExecutionPermissions,
    ExecutionTimeouts, FailOrSuspendDagRunTurnCommand, ForgeWorktreeRef, LaunchUnknownReason,
    LeaseRef, McpGrant, OperationsCatalog, SnapshotValidationError,
    execution_snapshot_scope_for_dag_run,
};
use heterarchy_orchestration_sessions::{
    AgentProfileCatalog, AgentProfileId, AgentProfileLifecycleState, AgentProfileRevision,
    ExecutionPreference,
};
use tokio::sync::Semaphore;
use uuid::Uuid;

pub(super) use self::guards::WorkingTurnDropGuard;
use self::guards::{
    InflightMemberGuard, InflightMembersMap, InflightTurnEntry, inflight_entry_still_present,
    wait_for_inflight_entry_removal,
};
use self::prompt::build_dag_run_execution_context;
use crate::execution_supervisor::{
    CliExecutionContext, ExecutionCancellation, ExecutionRunner, ExecutionSupervisor,
    ExecutionSupervisorError, LocalProcessRunner, SupervisionOutcome,
};
use crate::{CatalogHandle, OrchestrationRuntime};

use super::{
    DEFAULT_DAG_RUN_SUPERVISION_SLOTS, DEFAULT_QUOTA_EXIT_CODE, DagRunDispatchError,
    MAX_SPAWNING_PARENT_SLOTS, member_requires_parent_spawner_slot,
};

const OUT_OF_BAND_TERMINATION_GRACE: Duration = Duration::from_millis(250);

/// Classification of a spawned `CLI` exit code at an attempt boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagRunExitClassification {
    CleanSuccess,
    QuotaExhausted,
    FatalStop,
    TransientCrash,
}

/// Deterministic exit-code policy mapping process exit codes to DAG-run member transitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunExitPolicy {
    quota_exit_codes: BTreeSet<i32>,
    fatal_stop_exit_codes: BTreeSet<i32>,
}

impl Default for DagRunExitPolicy {
    fn default() -> Self {
        let mut quota_exit_codes = BTreeSet::new();
        quota_exit_codes.insert(DEFAULT_QUOTA_EXIT_CODE);
        Self {
            quota_exit_codes,
            fatal_stop_exit_codes: BTreeSet::new(),
        }
    }
}

impl DagRunExitPolicy {
    /// Add an exit code that triggers `Working -> SuspendedQuota` while preserving `committed_seen_seq`.
    #[must_use]
    pub fn with_quota_exit_code(mut self, exit_code: i32) -> Self {
        if exit_code != 0 {
            self.fatal_stop_exit_codes.remove(&exit_code);
            self.quota_exit_codes.insert(exit_code);
        }
        self
    }

    /// Add an exit code that transitions a failing member directly to `Stopped`.
    #[must_use]
    pub fn with_fatal_stop_exit_code(mut self, exit_code: i32) -> Self {
        if exit_code != 0 {
            self.quota_exit_codes.remove(&exit_code);
            self.fatal_stop_exit_codes.insert(exit_code);
        }
        self
    }

    /// Deterministically classify an observed process `exit_code`.
    #[must_use]
    pub fn classify_exit_code(&self, exit_code: i32) -> DagRunExitClassification {
        if exit_code == 0 {
            DagRunExitClassification::CleanSuccess
        } else if self.quota_exit_codes.contains(&exit_code) {
            DagRunExitClassification::QuotaExhausted
        } else if self.fatal_stop_exit_codes.contains(&exit_code) {
            DagRunExitClassification::FatalStop
        } else {
            DagRunExitClassification::TransientCrash
        }
    }
}

/// Request parameters for dispatching one single-flight `WakeQueued` DAG-run member turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunDispatchTurnRequest {
    pub snapshot_request_id: Uuid,
    pub snapshot_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub activity_id: ActivityId,
    pub default_worktree: ForgeWorktreeRef,
    pub lease: LeaseRef,
    pub mcp_grant: Option<McpGrant>,
    pub permissions: ExecutionPermissions,
    pub timeouts: ExecutionTimeouts,
    pub dispatched_at_ms: i64,
    pub clean_exit_output: Option<DagRunTurnOutput>,
    pub allow_subagents: bool,
}

/// Durable member-state transition applied when a supervised DAG-run turn finishes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagRunTurnDisposition {
    Completed {
        member: DagRunMemberRecord,
        exit_code: i32,
    },
    SuspendedQuota {
        member: DagRunMemberRecord,
        exit_code: i32,
    },
    TransientFailed {
        member: DagRunMemberRecord,
        exit_code: Option<i32>,
        timed_out: bool,
    },
    Stopped {
        member: DagRunMemberRecord,
        exit_code: Option<i32>,
    },
    CancelledWhileWorking {
        member: DagRunMemberRecord,
    },
}

impl DagRunTurnDisposition {
    /// Return the post-turn [`DagRunMemberRecord`].
    #[must_use]
    pub const fn member(&self) -> &DagRunMemberRecord {
        match self {
            Self::Completed { member, .. }
            | Self::SuspendedQuota { member, .. }
            | Self::TransientFailed { member, .. }
            | Self::Stopped { member, .. }
            | Self::CancelledWhileWorking { member } => member,
        }
    }
}

/// Complete receipt returned by [`DagRunRuntimeDispatcher::dispatch_member_turn`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunDispatchedTurnOutcome {
    pub claimed_batch: DagRunClaimedTurnBatch,
    pub committed_snapshot: AssignmentExecutionSnapshot,
    pub supervision: SupervisionOutcome,
    pub disposition: DagRunTurnDisposition,
    pub used_parent_spawner_slot: bool,
}

/// Optional callback invoked immediately after a `WakeQueued -> Working`
/// turn batch and [`AssignmentExecutionSnapshot`] are durably committed,
/// strictly before child process supervision blocks.
pub type SnapshotCommittedHook =
    Arc<dyn Fn(&DagRunClaimedTurnBatch, &AssignmentExecutionSnapshot) + Send + Sync>;

/// Single-flight on-demand DAG-run turn dispatcher enforcing `6/8` parent-slot
/// headroom, lazy pre-spawn [`AssignmentExecutionSnapshot`] freezing, and lossless
/// quota failover.
pub struct DagRunRuntimeDispatcher<R = LocalProcessRunner> {
    pub(super) operations: Arc<Mutex<OperationsCatalog>>,
    pub(super) profiles: Arc<Mutex<AgentProfileCatalog>>,
    owner_pin: Option<Arc<std::fs::File>>,
    pub(super) supervisor: ExecutionSupervisor<R>,
    total_dispatch_slots: Arc<Semaphore>,
    parent_spawner_slots: Arc<Semaphore>,
    inflight_members: InflightMembersMap,
    exit_policy: DagRunExitPolicy,
    orchestration_backend_addr: Option<SocketAddr>,
    worker_bearer_file: Option<PathBuf>,
    on_snapshot_committed: Option<SnapshotCommittedHook>,
    total_slot_capacity: usize,
    parent_slot_capacity: usize,
}

impl<R> Clone for DagRunRuntimeDispatcher<R> {
    fn clone(&self) -> Self {
        Self {
            operations: Arc::clone(&self.operations),
            profiles: Arc::clone(&self.profiles),
            owner_pin: self.owner_pin.as_ref().map(Arc::clone),
            supervisor: self.supervisor.clone(),
            total_dispatch_slots: Arc::clone(&self.total_dispatch_slots),
            parent_spawner_slots: Arc::clone(&self.parent_spawner_slots),
            inflight_members: Arc::clone(&self.inflight_members),
            exit_policy: self.exit_policy.clone(),
            orchestration_backend_addr: self.orchestration_backend_addr,
            worker_bearer_file: self.worker_bearer_file.clone(),
            on_snapshot_committed: self.on_snapshot_committed.as_ref().map(Arc::clone),
            total_slot_capacity: self.total_slot_capacity,
            parent_slot_capacity: self.parent_slot_capacity,
        }
    }
}

impl<R> std::fmt::Debug for DagRunRuntimeDispatcher<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DagRunRuntimeDispatcher")
            .field("total_slot_capacity", &self.total_slot_capacity)
            .field("parent_slot_capacity", &self.parent_slot_capacity)
            .field(
                "available_total_slots",
                &self.total_dispatch_slots.available_permits(),
            )
            .field(
                "available_parent_slots",
                &self.parent_spawner_slots.available_permits(),
            )
            .field(
                "orchestration_backend_addr",
                &self.orchestration_backend_addr,
            )
            .field(
                "worker_bearer_file",
                &self.worker_bearer_file.as_ref().map(|_| "[REDACTED_PATH]"),
            )
            .finish_non_exhaustive()
    }
}

impl<R: ExecutionRunner + 'static> DagRunRuntimeDispatcher<R> {
    /// Construct a [`DagRunRuntimeDispatcher`] over shared catalog mutexes and an [`ExecutionRunner`],
    /// initialized to `8` total slots and `6` spawning-parent slots (`2` reserved leaf headroom slots).
    #[must_use]
    pub fn new(
        operations: Arc<Mutex<OperationsCatalog>>,
        profiles: Arc<Mutex<AgentProfileCatalog>>,
        runner: R,
    ) -> Self {
        let supervisor = ExecutionSupervisor::new(Arc::clone(&operations), runner);
        Self {
            operations,
            profiles,
            owner_pin: None,
            supervisor,
            total_dispatch_slots: Arc::new(Semaphore::new(DEFAULT_DAG_RUN_SUPERVISION_SLOTS)),
            parent_spawner_slots: Arc::new(Semaphore::new(MAX_SPAWNING_PARENT_SLOTS)),
            inflight_members: Arc::new(Mutex::new(BTreeMap::new())),
            exit_policy: DagRunExitPolicy::default(),
            orchestration_backend_addr: None,
            worker_bearer_file: None,
            on_snapshot_committed: None,
            total_slot_capacity: DEFAULT_DAG_RUN_SUPERVISION_SLOTS,
            parent_slot_capacity: MAX_SPAWNING_PARENT_SLOTS,
        }
    }

    /// Construct a [`DagRunRuntimeDispatcher`] from runtime [`CatalogHandle`]s, retaining the
    /// data-root owner pin across background tasks.
    #[must_use]
    pub fn from_catalog_handles(
        operations_handle: &CatalogHandle<OperationsCatalog>,
        profiles_handle: &CatalogHandle<AgentProfileCatalog>,
        runner: R,
    ) -> Self {
        let supervisor = ExecutionSupervisor::from_catalog_handle(operations_handle, runner);
        Self {
            operations: Arc::clone(&operations_handle.catalog),
            profiles: Arc::clone(&profiles_handle.catalog),
            owner_pin: Some(Arc::clone(&operations_handle.owner_pin)),
            supervisor,
            total_dispatch_slots: Arc::new(Semaphore::new(DEFAULT_DAG_RUN_SUPERVISION_SLOTS)),
            parent_spawner_slots: Arc::new(Semaphore::new(MAX_SPAWNING_PARENT_SLOTS)),
            inflight_members: Arc::new(Mutex::new(BTreeMap::new())),
            exit_policy: DagRunExitPolicy::default(),
            orchestration_backend_addr: None,
            worker_bearer_file: None,
            on_snapshot_committed: None,
            total_slot_capacity: DEFAULT_DAG_RUN_SUPERVISION_SLOTS,
            parent_slot_capacity: MAX_SPAWNING_PARENT_SLOTS,
        }
    }

    /// Construct a [`DagRunRuntimeDispatcher`] directly from an [`OrchestrationRuntime`].
    #[must_use]
    pub fn from_runtime(runtime: &OrchestrationRuntime, runner: R) -> Self {
        let ops_handle = runtime.operations_catalog();
        let profiles_handle = runtime.profile_catalog();
        Self::from_catalog_handles(&ops_handle, &profiles_handle, runner)
    }

    /// Override the exit-code classification policy.
    #[must_use]
    pub fn with_exit_policy(mut self, exit_policy: DagRunExitPolicy) -> Self {
        self.exit_policy = exit_policy;
        self
    }

    /// Register a non-blocking callback invoked immediately after a turn claim
    /// and [`AssignmentExecutionSnapshot`] commit succeed (with zero catalog locks held)
    /// and before child process supervision blocks.
    #[must_use]
    pub fn with_snapshot_committed_hook<F>(mut self, hook: F) -> Self
    where
        F: Fn(&DagRunClaimedTurnBatch, &AssignmentExecutionSnapshot) + Send + Sync + 'static,
    {
        self.on_snapshot_committed = Some(Arc::new(hook));
        self
    }

    /// Configure the loopback Orchestration HTTP backend socket address forwarded
    /// into spawned worker environments via `HETERARCHY_ORCHESTRATION_BACKEND_ADDR`.
    ///
    /// # Errors
    /// Rejects non-loopback or zero-port addresses.
    pub fn with_orchestration_backend_addr(
        mut self,
        addr: SocketAddr,
    ) -> Result<Self, DagRunDispatchError> {
        let _ = CliExecutionContext::new().with_orchestration_backend_addr(addr)?;
        self.orchestration_backend_addr = Some(addr);
        Ok(self)
    }

    /// Configure a validated bearer-token file path forwarded into spawned worker
    /// environments via `HETERARCHY_ORCHESTRATION_BEARER_FILE`.
    ///
    /// # Errors
    /// Rejects empty, relative, `/Volumes/256.SSD/RustBuild`-scoped, missing,
    /// symlinked, non-regular, zero-byte, or oversized (`> 4096` byte) paths
    /// without reading token bytes.
    pub fn with_worker_bearer_file(
        mut self,
        path: PathBuf,
    ) -> Result<Self, ExecutionSupervisorError> {
        let validated = CliExecutionContext::new().with_bearer_file(path)?;
        self.worker_bearer_file = validated.bearer_file().map(Path::to_path_buf);
        Ok(self)
    }

    /// Optionally configure a validated bearer-token file path forwarded into
    /// spawned worker environments via `HETERARCHY_ORCHESTRATION_BEARER_FILE`.
    ///
    /// # Errors
    /// Propagates [`Self::with_worker_bearer_file`] validation failures when
    /// `Some(path)` is supplied.
    pub fn with_optional_worker_bearer_file(
        self,
        path: Option<PathBuf>,
    ) -> Result<Self, ExecutionSupervisorError> {
        match path {
            Some(path) => self.with_worker_bearer_file(path),
            None => Ok(self),
        }
    }

    /// Configure custom `(total_slots, parent_slots)` capacities while enforcing positive leaf headroom
    /// (`total_slots > parent_slots`) and `parent_slots <= MAX_SPAWNING_PARENT_SLOTS`.
    ///
    /// # Errors
    /// Rejects `parent_slots == 0`, `parent_slots > MAX_SPAWNING_PARENT_SLOTS`, or `total_slots <= parent_slots`.
    pub fn with_slot_limits(
        mut self,
        total_slots: usize,
        parent_slots: usize,
    ) -> Result<Self, DagRunDispatchError> {
        if parent_slots == 0
            || parent_slots > MAX_SPAWNING_PARENT_SLOTS
            || total_slots <= parent_slots
        {
            return Err(DagRunDispatchError::InvalidSlotConfiguration {
                total_slots,
                parent_slots,
            });
        }
        self.supervisor = self
            .supervisor
            .with_max_concurrent_supervisions(total_slots)?;
        self.total_dispatch_slots = Arc::new(Semaphore::new(total_slots));
        self.parent_spawner_slots = Arc::new(Semaphore::new(parent_slots));
        self.total_slot_capacity = total_slots;
        self.parent_slot_capacity = parent_slots;
        Ok(self)
    }

    #[must_use]
    pub const fn supervisor(&self) -> &ExecutionSupervisor<R> {
        &self.supervisor
    }

    #[must_use]
    pub fn worker_bearer_file(&self) -> Option<&Path> {
        self.worker_bearer_file.as_deref()
    }

    #[must_use]
    pub fn available_total_slots(&self) -> usize {
        self.total_dispatch_slots.available_permits()
    }

    #[must_use]
    pub fn available_parent_spawner_slots(&self) -> usize {
        self.parent_spawner_slots.available_permits()
    }

    /// Returns the number of reserved leaf-only slots currently guaranteed immune to
    /// spawning-parent acquisition.
    #[must_use]
    pub fn available_leaf_headroom_slots(&self) -> usize {
        self.total_dispatch_slots
            .available_permits()
            .saturating_sub(self.parent_spawner_slots.available_permits())
    }

    /// Signal cooperative cancellation for every in-flight dispatched turn belonging to
    /// `dag_run_id`.
    #[must_use]
    pub fn cancel_inflight_run(&self, dag_run_id: Uuid) -> usize {
        let cancellations: Vec<ExecutionCancellation> = self
            .inflight_members
            .lock()
            .map(|guard| {
                guard
                    .iter()
                    .filter(|((run_id, _), _)| *run_id == dag_run_id)
                    .map(|(_, entry)| entry.cancellation.clone())
                    .collect()
            })
            .unwrap_or_default();
        let count = cancellations.len();
        for cancellation in cancellations {
            cancellation.cancel();
        }
        count
    }

    /// Signal cancellation for all in-flight turns of `dag_run_id` and await their
    /// process-group termination and reaping up to `wait_budget`.
    pub async fn cancel_and_wait_inflight_run(
        &self,
        dag_run_id: Uuid,
        wait_budget: Duration,
    ) -> usize {
        self.terminate_and_wait_inflight_run(dag_run_id, wait_budget, false)
            .await
    }

    /// Signal cooperative pause for all in-flight turns of `dag_run_id`, terminating
    /// active child process groups while returning each paused member from `WORKING`
    /// back to `WAKE_QUEUED` (preserving `committed_seen_seq` without consuming a turn).
    pub async fn pause_and_wait_inflight_run(
        &self,
        dag_run_id: Uuid,
        wait_budget: Duration,
    ) -> usize {
        self.terminate_and_wait_inflight_run(dag_run_id, wait_budget, true)
            .await
    }

    async fn terminate_and_wait_inflight_run(
        &self,
        dag_run_id: Uuid,
        wait_budget: Duration,
        requeue_on_cancel: bool,
    ) -> usize {
        let targets: Vec<((Uuid, Uuid), InflightTurnEntry)> = self
            .inflight_members
            .lock()
            .map(|guard| {
                guard
                    .iter()
                    .filter(|((run_id, _), _)| *run_id == dag_run_id)
                    .map(|(&key, entry)| (key, entry.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let count = targets.len();
        for (_, entry) in &targets {
            if requeue_on_cancel {
                entry.mark_requeue_on_cancel();
            }
            entry.cancellation.cancel();
        }
        if targets.is_empty() || wait_budget.is_zero() {
            return count;
        }
        let inflight = Arc::clone(&self.inflight_members);
        let wait_result = tokio::time::timeout(wait_budget, async {
            for (key, entry) in &targets {
                wait_for_inflight_entry_removal(&inflight, *key, &entry.completed).await;
            }
        })
        .await;
        if wait_result.is_err() {
            for (key, entry) in &targets {
                if inflight_entry_still_present(&self.inflight_members, *key, &entry.completed)
                    && let Some(snapshot_id) = entry.prepared_snapshot_id()
                {
                    let _ = self
                        .supervisor
                        .terminate_spawned_snapshot_out_of_band(
                            snapshot_id,
                            OUT_OF_BAND_TERMINATION_GRACE,
                        )
                        .await;
                }
            }
        }
        count
    }

    /// Signal cooperative cancellation for a single in-flight dispatched member turn.
    #[must_use]
    pub fn cancel_inflight_member(&self, dag_run_id: Uuid, member_id: Uuid) -> bool {
        let cancellation = self
            .inflight_members
            .lock()
            .ok()
            .and_then(|guard| guard.get(&(dag_run_id, member_id)).cloned())
            .map(|entry| entry.cancellation);
        if let Some(cancellation) = cancellation {
            cancellation.cancel();
            true
        } else {
            false
        }
    }

    /// Signal cancellation for a single in-flight member turn and await its termination
    /// and reaping up to `wait_budget`.
    pub async fn cancel_and_wait_inflight_member(
        &self,
        dag_run_id: Uuid,
        member_id: Uuid,
        wait_budget: Duration,
    ) -> bool {
        let key = (dag_run_id, member_id);
        let target = self
            .inflight_members
            .lock()
            .ok()
            .and_then(|guard| guard.get(&key).cloned());
        let Some(entry) = target else {
            return false;
        };
        entry.cancellation.cancel();
        if !wait_budget.is_zero() {
            let wait_result = tokio::time::timeout(
                wait_budget,
                wait_for_inflight_entry_removal(&self.inflight_members, key, &entry.completed),
            )
            .await;
            if wait_result.is_err()
                && inflight_entry_still_present(&self.inflight_members, key, &entry.completed)
                && let Some(snapshot_id) = entry.prepared_snapshot_id()
            {
                let _ = self
                    .supervisor
                    .terminate_spawned_snapshot_out_of_band(
                        snapshot_id,
                        OUT_OF_BAND_TERMINATION_GRACE,
                    )
                    .await;
            }
        }
        true
    }

    /// Dispatch one `WakeQueued` DAG-run member turn.
    ///
    /// # Errors
    /// Rejects duplicate in-flight turns, non-`WakeQueued` members, inactive/missing profiles,
    /// snapshot validation mismatches, spawn/supervision errors, or catalog failures.
    pub async fn dispatch_member_turn(
        &self,
        request: DagRunDispatchTurnRequest,
    ) -> Result<DagRunDispatchedTurnOutcome, DagRunDispatchError> {
        self.dispatch_member_turn_with_clean_exit_hook(request, |_, _| async { Ok(None) })
            .await
    }

    /// Dispatch one `WakeQueued` DAG-run member turn and run `on_clean_exit` after a clean
    /// exit-code (`DagRunExitClassification::CleanSuccess`) supervision before durably completing
    /// the member turn in `OperationsCatalog`.
    ///
    /// # Errors
    /// Rejects duplicate in-flight turns, non-`WakeQueued` members, inactive/missing profiles,
    /// snapshot validation mismatches, spawn/supervision errors, clean-exit hook errors, or
    /// catalog failures.
    pub async fn dispatch_member_turn_with_clean_exit_hook<F, Fut>(
        &self,
        request: DagRunDispatchTurnRequest,
        on_clean_exit: F,
    ) -> Result<DagRunDispatchedTurnOutcome, DagRunDispatchError>
    where
        F: FnOnce(&DagRunDispatchTurnRequest, &AssignmentExecutionSnapshot) -> Fut + Send + 'static,
        Fut:
            Future<Output = Result<Option<DagRunTurnOutput>, DagRunDispatchError>> + Send + 'static,
    {
        let (inflight_guard, cancellation) = InflightMemberGuard::try_acquire(
            &self.inflight_members,
            request.dag_run_id,
            request.member_id,
        )?;

        let needs_parent_slot = self.inspect_pre_slot_requirement(
            request.workspace_id,
            request.dag_run_id,
            request.member_id,
        )?;

        let parent_permit = if needs_parent_slot {
            let permit = tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    return Err(DagRunDispatchError::Supervisor(
                        ExecutionSupervisorError::CancelledBeforeSpawn,
                    ));
                }
                acquired = Arc::clone(&self.parent_spawner_slots).acquire_owned() => {
                    acquired.map_err(|_| DagRunDispatchError::SemaphoreClosed)?
                }
            };
            Some(permit)
        } else {
            None
        };

        let total_permit = tokio::select! {
            biased;
            () = cancellation.cancelled() => {
                return Err(DagRunDispatchError::Supervisor(
                    ExecutionSupervisorError::CancelledBeforeSpawn,
                ));
            }
            acquired = Arc::clone(&self.total_dispatch_slots).acquire_owned() => {
                acquired.map_err(|_| DagRunDispatchError::SemaphoreClosed)?
            }
        };

        if cancellation.is_cancelled() {
            return Err(DagRunDispatchError::Supervisor(
                ExecutionSupervisorError::CancelledBeforeSpawn,
            ));
        }

        let guards = ClaimedTurnGuards {
            needs_parent_slot,
            inflight_guard,
            _parent_permit: parent_permit,
            _total_permit: total_permit,
        };
        let dispatcher = self.clone();
        tokio::spawn(async move {
            dispatcher
                .execute_claimed_turn_owned(request, guards, cancellation, on_clean_exit)
                .await
        })
        .await
        .map_err(|_| {
            DagRunDispatchError::Supervisor(ExecutionSupervisorError::BlockingTaskJoinFailed)
        })?
    }

    async fn execute_claimed_turn_owned<F, Fut>(
        self,
        mut request: DagRunDispatchTurnRequest,
        guards: ClaimedTurnGuards,
        cancellation: ExecutionCancellation,
        on_clean_exit: F,
    ) -> Result<DagRunDispatchedTurnOutcome, DagRunDispatchError>
    where
        F: FnOnce(&DagRunDispatchTurnRequest, &AssignmentExecutionSnapshot) -> Fut + Send + 'static,
        Fut:
            Future<Output = Result<Option<DagRunTurnOutput>, DagRunDispatchError>> + Send + 'static,
    {
        let needs_parent_slot = guards.needs_parent_slot;

        if cancellation.is_cancelled() {
            return Err(DagRunDispatchError::Supervisor(
                ExecutionSupervisorError::CancelledBeforeSpawn,
            ));
        }
        let (claimed_batch, committed_snapshot) = self.claim_and_seal_snapshot(&request)?;
        guards
            .inflight_guard
            .record_prepared_snapshot_id(committed_snapshot.snapshot_id());
        if let Some(hook) = &self.on_snapshot_committed {
            hook(&claimed_batch, &committed_snapshot);
        }
        let turn_policy = self.load_turn_policy_context(
            request.workspace_id,
            request.dag_run_id,
            &claimed_batch,
        )?;
        let attempt_key = committed_snapshot.attempt_key();
        let mut working_guard = WorkingTurnDropGuard::arm(
            Arc::clone(&self.operations),
            request.workspace_id,
            request.dag_run_id,
            request.member_id,
            committed_snapshot.snapshot_id(),
            attempt_key,
            request.dispatched_at_ms,
        );
        let supervision_result = match build_dag_run_execution_context(
            &request,
            &claimed_batch,
            Some(&turn_policy),
            self.orchestration_backend_addr,
            self.worker_bearer_file.as_deref(),
        ) {
            Ok(context) => {
                self.supervisor
                    .supervise_attempt_with_context_and_cancellation(
                        attempt_key,
                        context,
                        cancellation,
                    )
                    .await
            }
            Err(context_err) => Err(context_err),
        };
        if let Ok(SupervisionOutcome::Exited { exit_code, .. }) = &supervision_result
            && self.exit_policy.classify_exit_code(*exit_code)
                == DagRunExitClassification::CleanSuccess
            && request.clean_exit_output.is_none()
        {
            request.clean_exit_output = on_clean_exit(&request, &committed_snapshot).await?;
        }
        let requeue_on_cancel = guards.inflight_guard.requeue_on_cancel();
        let (supervision, disposition) = self.finalize_supervised_turn(
            &request,
            &committed_snapshot,
            supervision_result,
            requeue_on_cancel,
        )?;
        working_guard.disarm();
        drop(guards);

        Ok(DagRunDispatchedTurnOutcome {
            claimed_batch,
            committed_snapshot,
            supervision,
            disposition,
            used_parent_spawner_slot: needs_parent_slot,
        })
    }

    pub(super) fn lock_operations(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, OperationsCatalog>, DagRunDispatchError> {
        self.operations
            .lock()
            .map_err(|_| DagRunDispatchError::OperationsCatalogPoisoned)
    }

    pub(super) fn lock_profiles(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, AgentProfileCatalog>, DagRunDispatchError> {
        self.profiles
            .lock()
            .map_err(|_| DagRunDispatchError::ProfileCatalogPoisoned)
    }

    fn inspect_pre_slot_requirement(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        member_id: Uuid,
    ) -> Result<bool, DagRunDispatchError> {
        let catalog = self.lock_operations()?;
        let snapshot = catalog
            .get_dag_run_snapshot(workspace_id, dag_run_id)?
            .ok_or(DagRunError::NotFound("dag run"))?;
        if snapshot.run().state().is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot dispatch member on terminal DAG run",
            )
            .into());
        }
        let member = snapshot
            .members()
            .iter()
            .find(|candidate| candidate.member_id() == member_id)
            .ok_or(DagRunError::NotFound("dag run member"))?;
        if member.member_state() != DagRunMemberState::WakeQueued {
            return Err(DagRunDispatchError::MemberNotWakeQueued {
                member_id,
                state: member.member_state(),
            });
        }
        Ok(member_requires_parent_spawner_slot(snapshot.run(), member))
    }

    fn resolve_live_profile(
        &self,
        profile_id: AgentProfileId,
    ) -> Result<(ExecutionPreference, AgentProfileRevision), DagRunDispatchError> {
        let guard = self.lock_profiles()?;
        let profile = guard
            .resolve(profile_id)?
            .ok_or(DagRunDispatchError::ProfileMissing(profile_id))?;
        if profile.lifecycle_state() != AgentProfileLifecycleState::Active {
            return Err(DagRunDispatchError::ProfileInactive(profile_id));
        }
        let preference = profile
            .execution_preference()
            .cloned()
            .ok_or(SnapshotValidationError::MissingExecutionPreference)?;
        Ok((preference, profile.revision()))
    }

    fn load_turn_policy_context(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        claimed_batch: &DagRunClaimedTurnBatch,
    ) -> Result<prompt::DagRunTurnPolicyContext, DagRunDispatchError> {
        let current_member = claimed_batch.member();
        let current_role = current_member.role_kind();
        let batch_authors: BTreeSet<&str> = claimed_batch
            .events()
            .iter()
            .map(DagRunEventRecord::author_name)
            .collect();

        let (
            max_members,
            active_member_count,
            max_spawn_depth,
            required_verifier_quorum,
            excluded_models,
            converged_commit_oid,
            converged_diff_digest_hex,
            upstream_candidates,
            acceptance_criteria,
        ) = {
            let catalog = self.lock_operations()?;
            let snapshot = catalog
                .get_dag_run_snapshot(workspace_id, dag_run_id)?
                .ok_or(DagRunError::NotFound("dag run"))?;
            let run = snapshot.run();
            let active_count = snapshot
                .members()
                .iter()
                .filter(|member| member.member_state() != DagRunMemberState::Killed)
                .count();
            let excluded =
                catalog.effective_dag_run_excluded_models(workspace_id, Some(dag_run_id))?;
            let converged_oid = run
                .converged_commit_oid()
                .map(|oid| oid.as_str().to_owned());
            let converged_digest = run.converged_diff_digest().map(encode_lower_hex_32);
            let candidates = collect_upstream_snapshot_targets(
                &catalog,
                &snapshot,
                current_member.member_id(),
                current_role,
                &batch_authors,
            )?;
            let criteria = catalog
                .list_dag_run_acceptance_criteria(workspace_id, dag_run_id)?
                .into_iter()
                .map(|criterion| {
                    (
                        criterion.criterion_id().to_owned(),
                        criterion.text().to_owned(),
                    )
                })
                .collect::<Vec<_>>();
            (
                run.max_members(),
                active_count,
                run.max_spawn_depth(),
                run.required_verifier_quorum(),
                excluded,
                converged_oid,
                converged_digest,
                candidates,
                criteria,
            )
        };

        let upstream_turn_outputs =
            collect_upstream_turn_summaries(self.supervisor.runner(), upstream_candidates);

        Ok(prompt::DagRunTurnPolicyContext {
            max_members,
            active_member_count,
            max_spawn_depth,
            required_verifier_quorum,
            excluded_models,
            converged_commit_oid,
            converged_diff_digest_hex,
            upstream_turn_outputs,
            acceptance_criteria,
        })
    }

    pub(super) fn claim_and_seal_snapshot(
        &self,
        request: &DagRunDispatchTurnRequest,
    ) -> Result<(DagRunClaimedTurnBatch, AssignmentExecutionSnapshot), DagRunDispatchError> {
        let profile_id = {
            let catalog = self.lock_operations()?;
            let run_snap = catalog
                .get_dag_run_snapshot(request.workspace_id, request.dag_run_id)?
                .ok_or(DagRunError::NotFound("dag run"))?;
            let member = run_snap
                .members()
                .iter()
                .find(|candidate| candidate.member_id() == request.member_id)
                .ok_or(DagRunError::NotFound("dag run member"))?;
            if member.member_state() != DagRunMemberState::WakeQueued {
                return Err(DagRunDispatchError::MemberNotWakeQueued {
                    member_id: request.member_id,
                    state: member.member_state(),
                });
            }
            member.identity().profile_id()
        };

        let (preference, profile_revision) = self.resolve_live_profile(profile_id)?;

        let mut catalog = self.lock_operations()?;
        catalog.ensure_dag_run_model_allowed(
            request.workspace_id,
            Some(request.dag_run_id),
            preference.preferred_model(),
        )?;
        let claimed_batch = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id: request.workspace_id,
            dag_run_id: request.dag_run_id,
            member_id: request.member_id,
            snapshot_id: request.snapshot_id,
            claimed_at_ms: request.dispatched_at_ms,
        })?;

        let seal_result = build_and_commit_member_snapshot(
            &mut catalog,
            request,
            claimed_batch.member(),
            &preference,
            profile_revision,
        );

        match seal_result {
            Ok(committed_snapshot) => Ok((claimed_batch, committed_snapshot)),
            Err(seal_err) => {
                let _ =
                    catalog.fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
                        workspace_id: request.workspace_id,
                        dag_run_id: request.dag_run_id,
                        member_id: request.member_id,
                        expected_snapshot_id: request.snapshot_id,
                        disposition: DagRunTurnFailureDisposition::TransientRetry,
                        consume_turn: false,
                        observed_at_ms: request.dispatched_at_ms,
                    });
                Err(seal_err)
            }
        }
    }

    fn finalize_supervised_turn(
        &self,
        request: &DagRunDispatchTurnRequest,
        snapshot: &AssignmentExecutionSnapshot,
        supervision_result: Result<SupervisionOutcome, ExecutionSupervisorError>,
        requeue_on_cancel: bool,
    ) -> Result<(SupervisionOutcome, DagRunTurnDisposition), DagRunDispatchError> {
        match supervision_result {
            Ok(outcome) => {
                let observed_at_ms = outcome
                    .ledger()
                    .updated_at_ms()
                    .max(request.dispatched_at_ms);
                let mut catalog = self.lock_operations()?;
                if let Some(killed) = find_concurrently_killed_member(
                    &catalog,
                    request.workspace_id,
                    request.dag_run_id,
                    request.member_id,
                )? {
                    return Ok((
                        outcome,
                        DagRunTurnDisposition::CancelledWhileWorking { member: killed },
                    ));
                }
                let disposition = self.apply_outcome_to_catalog(
                    &mut catalog,
                    request,
                    snapshot.snapshot_id(),
                    &outcome,
                    observed_at_ms,
                    requeue_on_cancel,
                )?;
                Ok((outcome, disposition))
            }
            Err(supervisor_err) => {
                let failure_disposition = if matches!(
                    supervisor_err,
                    ExecutionSupervisorError::CancelledBeforeSpawn
                ) && requeue_on_cancel
                {
                    DagRunTurnFailureDisposition::TransientRetry
                } else if matches!(
                    supervisor_err,
                    ExecutionSupervisorError::OwnershipMismatch { .. }
                        | ExecutionSupervisorError::CancelledBeforeSpawn
                ) {
                    DagRunTurnFailureDisposition::Stopped
                } else {
                    DagRunTurnFailureDisposition::TransientRetry
                };
                if let Ok(mut catalog) = self.lock_operations() {
                    let _ = catalog.fail_or_suspend_dag_run_member_turn(
                        FailOrSuspendDagRunTurnCommand {
                            workspace_id: request.workspace_id,
                            dag_run_id: request.dag_run_id,
                            member_id: request.member_id,
                            expected_snapshot_id: snapshot.snapshot_id(),
                            disposition: failure_disposition,
                            consume_turn: false,
                            observed_at_ms: request.dispatched_at_ms,
                        },
                    );
                }
                Err(DagRunDispatchError::Supervisor(supervisor_err))
            }
        }
    }

    fn apply_outcome_to_catalog(
        &self,
        catalog: &mut OperationsCatalog,
        request: &DagRunDispatchTurnRequest,
        snapshot_id: Uuid,
        outcome: &SupervisionOutcome,
        observed_at_ms: i64,
        requeue_on_cancel: bool,
    ) -> Result<DagRunTurnDisposition, DagRunDispatchError> {
        match outcome {
            SupervisionOutcome::Exited { exit_code, .. } => self.apply_exited_outcome_to_catalog(
                catalog,
                request,
                snapshot_id,
                *exit_code,
                observed_at_ms,
                requeue_on_cancel,
            ),
            SupervisionOutcome::TimedOut { .. } => {
                let member = catalog.fail_or_suspend_dag_run_member_turn(
                    FailOrSuspendDagRunTurnCommand {
                        workspace_id: request.workspace_id,
                        dag_run_id: request.dag_run_id,
                        member_id: request.member_id,
                        expected_snapshot_id: snapshot_id,
                        disposition: DagRunTurnFailureDisposition::TransientRetry,
                        consume_turn: true,
                        observed_at_ms,
                    },
                )?;
                Ok(DagRunTurnDisposition::TransientFailed {
                    member,
                    exit_code: None,
                    timed_out: true,
                })
            }
            SupervisionOutcome::Unknown { reason, .. } => {
                let disposition = match reason {
                    LaunchUnknownReason::ExecutionTimedOut => {
                        DagRunTurnFailureDisposition::TransientRetry
                    }
                    LaunchUnknownReason::ForcedTermination if requeue_on_cancel => {
                        DagRunTurnFailureDisposition::TransientRetry
                    }
                    LaunchUnknownReason::BootRecoveryAfterSpawn
                    | LaunchUnknownReason::OwnershipMismatch
                    | LaunchUnknownReason::ForcedTermination => {
                        DagRunTurnFailureDisposition::Stopped
                    }
                };
                let member = catalog.fail_or_suspend_dag_run_member_turn(
                    FailOrSuspendDagRunTurnCommand {
                        workspace_id: request.workspace_id,
                        dag_run_id: request.dag_run_id,
                        member_id: request.member_id,
                        expected_snapshot_id: snapshot_id,
                        disposition,
                        consume_turn: false,
                        observed_at_ms,
                    },
                )?;
                if matches!(disposition, DagRunTurnFailureDisposition::TransientRetry) {
                    Ok(DagRunTurnDisposition::TransientFailed {
                        member,
                        exit_code: None,
                        timed_out: matches!(reason, LaunchUnknownReason::ExecutionTimedOut),
                    })
                } else {
                    Ok(DagRunTurnDisposition::Stopped {
                        member,
                        exit_code: None,
                    })
                }
            }
        }
    }

    fn apply_exited_outcome_to_catalog(
        &self,
        catalog: &mut OperationsCatalog,
        request: &DagRunDispatchTurnRequest,
        snapshot_id: Uuid,
        exit_code: i32,
        observed_at_ms: i64,
        requeue_on_cancel: bool,
    ) -> Result<DagRunTurnDisposition, DagRunDispatchError> {
        let classification = self.exit_policy.classify_exit_code(exit_code);
        if requeue_on_cancel && classification != DagRunExitClassification::CleanSuccess {
            let member =
                catalog.fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
                    workspace_id: request.workspace_id,
                    dag_run_id: request.dag_run_id,
                    member_id: request.member_id,
                    expected_snapshot_id: snapshot_id,
                    disposition: DagRunTurnFailureDisposition::TransientRetry,
                    consume_turn: false,
                    observed_at_ms,
                })?;
            return Ok(DagRunTurnDisposition::TransientFailed {
                member,
                exit_code: Some(exit_code),
                timed_out: false,
            });
        }
        match classification {
            DagRunExitClassification::CleanSuccess => {
                let member = catalog.complete_dag_run_member_turn(&CompleteDagRunTurnCommand {
                    workspace_id: request.workspace_id,
                    dag_run_id: request.dag_run_id,
                    member_id: request.member_id,
                    expected_snapshot_id: snapshot_id,
                    output: request.clean_exit_output.clone(),
                    completed_at_ms: observed_at_ms,
                })?;
                Ok(DagRunTurnDisposition::Completed { member, exit_code })
            }
            DagRunExitClassification::QuotaExhausted => {
                let member = catalog.fail_or_suspend_dag_run_member_turn(
                    FailOrSuspendDagRunTurnCommand {
                        workspace_id: request.workspace_id,
                        dag_run_id: request.dag_run_id,
                        member_id: request.member_id,
                        expected_snapshot_id: snapshot_id,
                        disposition: DagRunTurnFailureDisposition::QuotaExceeded,
                        consume_turn: false,
                        observed_at_ms,
                    },
                )?;
                Ok(DagRunTurnDisposition::SuspendedQuota { member, exit_code })
            }
            DagRunExitClassification::FatalStop => {
                let member = catalog.fail_or_suspend_dag_run_member_turn(
                    FailOrSuspendDagRunTurnCommand {
                        workspace_id: request.workspace_id,
                        dag_run_id: request.dag_run_id,
                        member_id: request.member_id,
                        expected_snapshot_id: snapshot_id,
                        disposition: DagRunTurnFailureDisposition::Stopped,
                        consume_turn: true,
                        observed_at_ms,
                    },
                )?;
                Ok(DagRunTurnDisposition::Stopped {
                    member,
                    exit_code: Some(exit_code),
                })
            }
            DagRunExitClassification::TransientCrash => {
                let member = catalog.fail_or_suspend_dag_run_member_turn(
                    FailOrSuspendDagRunTurnCommand {
                        workspace_id: request.workspace_id,
                        dag_run_id: request.dag_run_id,
                        member_id: request.member_id,
                        expected_snapshot_id: snapshot_id,
                        disposition: DagRunTurnFailureDisposition::TransientRetry,
                        consume_turn: true,
                        observed_at_ms,
                    },
                )?;
                Ok(DagRunTurnDisposition::TransientFailed {
                    member,
                    exit_code: Some(exit_code),
                    timed_out: false,
                })
            }
        }
    }
}

fn build_and_commit_member_snapshot(
    catalog: &mut OperationsCatalog,
    request: &DagRunDispatchTurnRequest,
    claimed_member: &DagRunMemberRecord,
    preference: &ExecutionPreference,
    profile_revision: AgentProfileRevision,
) -> Result<AssignmentExecutionSnapshot, DagRunDispatchError> {
    let attempt = u32::try_from(claimed_member.attempt_epoch()).map_err(|_| {
        SnapshotValidationError::InvalidIdentity("dag run member attempt_epoch exceeds u32::MAX")
    })?;
    let (goal_id, dag_revision, node_id) = execution_snapshot_scope_for_dag_run(request.dag_run_id);
    let attempt_key = ExecutionAttemptKey::new(
        request.workspace_id,
        goal_id,
        dag_revision,
        node_id,
        AgentAssignmentId::from_uuid(request.member_id),
        attempt,
    )?;
    let worktree = claimed_member
        .worktree_path()
        .cloned()
        .unwrap_or_else(|| request.default_worktree.clone());
    let allow_write = request.permissions.allow_workspace_write()
        && claimed_member.workspace_mode() != DagRunWorkspaceMode::Inherit
        && matches!(
            claimed_member.role_kind(),
            DagRunRoleKind::Worker | DagRunRoleKind::Helper
        );
    let effective_permissions = ExecutionPermissions::new(
        allow_write,
        request.permissions.allow_local_shell(),
        request.permissions.allow_network(),
    );
    let parts = AssignmentExecutionSnapshotParts {
        snapshot_id: request.snapshot_id,
        attempt_key,
        activity_id: request.activity_id,
        profile_id: claimed_member.identity().profile_id(),
        profile_revision,
        resolved_engine: preference.cli_engine(),
        resolved_model: preference.preferred_model().to_owned(),
        resolved_reasoning: preference.preferred_reasoning().map(str::to_owned),
        role_prompt_digest: preference.role_prompt_ref(),
        worktree,
        lease: request.lease,
        mcp_grant: request.mcp_grant,
        permissions: effective_permissions,
        timeouts: request.timeouts,
        committed_at_ms: request.dispatched_at_ms,
    };
    let excluded_models = catalog
        .effective_dag_run_excluded_models(request.workspace_id, Some(request.dag_run_id))?;
    let snapshot = AssignmentExecutionSnapshot::resolve_from_profile_with_exclusions(
        parts,
        Some(preference),
        profile_revision,
        &excluded_models,
    )?;
    let (committed, _ledger) =
        catalog.commit_assignment_execution_snapshot(request.snapshot_request_id, &snapshot)?;
    Ok(committed)
}

struct ClaimedTurnGuards {
    needs_parent_slot: bool,
    inflight_guard: InflightMemberGuard,
    _parent_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    _total_permit: tokio::sync::OwnedSemaphorePermit,
}

fn find_concurrently_killed_member(
    catalog: &OperationsCatalog,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
) -> Result<Option<DagRunMemberRecord>, DagRunError> {
    let Some(snapshot) = catalog.get_dag_run_snapshot(workspace_id, dag_run_id)? else {
        return Ok(None);
    };
    Ok(snapshot
        .members()
        .iter()
        .find(|m| m.member_id() == member_id && m.member_state() == DagRunMemberState::Killed)
        .cloned())
}

struct UpstreamSnapshotTarget {
    roster_name: String,
    role_kind: DagRunRoleKind,
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
}

fn is_upstream_role_for(downstream: DagRunRoleKind, candidate: DagRunRoleKind) -> bool {
    match downstream {
        DagRunRoleKind::Monitor => false,
        DagRunRoleKind::Coordinator => matches!(
            candidate,
            DagRunRoleKind::Worker | DagRunRoleKind::Helper | DagRunRoleKind::Verifier
        ),
        DagRunRoleKind::Worker | DagRunRoleKind::Helper => candidate == DagRunRoleKind::Coordinator,
        DagRunRoleKind::Verifier => matches!(
            candidate,
            DagRunRoleKind::Coordinator | DagRunRoleKind::Worker | DagRunRoleKind::Helper
        ),
    }
}

fn collect_upstream_snapshot_targets(
    catalog: &OperationsCatalog,
    snapshot: &heterarchy_orchestration_operations::DagRunSnapshot,
    current_member_id: Uuid,
    current_role: DagRunRoleKind,
    batch_authors: &BTreeSet<&str>,
) -> Result<Vec<UpstreamSnapshotTarget>, DagRunDispatchError> {
    if current_role == DagRunRoleKind::Monitor {
        return Ok(Vec::new());
    }
    let eligible: Vec<&DagRunMemberRecord> = snapshot
        .members()
        .iter()
        .filter(|member| {
            member.member_id() != current_member_id
                && member.member_state() == DagRunMemberState::Waiting
                && member.turns_used() > 0
                && is_upstream_role_for(current_role, member.role_kind())
                && !batch_authors.contains(member.roster_name())
        })
        .collect();
    if eligible.is_empty() {
        return Ok(Vec::new());
    }
    let run = snapshot.run();
    let latest_map = catalog.list_latest_dag_run_member_snapshots(run)?;
    let (goal_id, dag_revision, node_id) = run.execution_snapshot_scope();
    let mut targets = Vec::with_capacity(eligible.len());
    for member in eligible {
        let Some(latest) = latest_map.get(&member.member_id()) else {
            continue;
        };
        let Ok(attempt_key) = ExecutionAttemptKey::new(
            run.workspace_id(),
            goal_id,
            dag_revision,
            node_id,
            AgentAssignmentId::from_uuid(member.member_id()),
            latest.attempt,
        ) else {
            continue;
        };
        targets.push(UpstreamSnapshotTarget {
            roster_name: member.roster_name().to_owned(),
            role_kind: member.role_kind(),
            snapshot_id: latest.snapshot_id,
            attempt_key,
        });
    }
    Ok(targets)
}

fn collect_upstream_turn_summaries<R: ExecutionRunner>(
    runner: &R,
    upstream_candidates: Vec<UpstreamSnapshotTarget>,
) -> Vec<prompt::CompletedUpstreamTurnSummary> {
    const MAX_UPSTREAM_MEMBER_SUMMARY_BYTES: usize = 40_960;
    const MAX_TOTAL_UPSTREAM_SUMMARY_BYTES: usize = 81_920;

    let mut outputs = Vec::new();
    let mut total_bytes: usize = 0;
    for target in upstream_candidates {
        if total_bytes >= MAX_TOTAL_UPSTREAM_SUMMARY_BYTES {
            break;
        }
        let remaining = MAX_TOTAL_UPSTREAM_SUMMARY_BYTES
            .saturating_sub(total_bytes)
            .min(MAX_UPSTREAM_MEMBER_SUMMARY_BYTES);
        if let Some(raw_text) =
            read_bounded_runner_output(runner, target.snapshot_id, target.attempt_key)
            && let Some(summary) = prompt::extract_clean_upstream_turn_summary(&raw_text, remaining)
        {
            total_bytes = total_bytes.saturating_add(summary.len());
            outputs.push(prompt::CompletedUpstreamTurnSummary {
                roster_name: target.roster_name,
                role_kind: target.role_kind,
                attempt: target.attempt_key.attempt(),
                summary,
            });
        }
    }
    outputs
}

fn read_bounded_runner_output<R: ExecutionRunner>(
    runner: &R,
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
) -> Option<String> {
    const MAX_SCAN_BYTES: usize = 1_048_576;
    let mut offset: u64 = 0;
    let mut collected = String::new();
    for _ in 0..32 {
        let chunk = runner
            .read_captured_snapshot_output(snapshot_id, attempt_key, offset)
            .ok()??;
        if !chunk.text().is_empty() {
            collected.push_str(chunk.text());
        }
        if chunk.closed() || chunk.offset() <= offset || collected.len() >= MAX_SCAN_BYTES {
            break;
        }
        offset = chunk.offset();
    }
    (!collected.is_empty()).then_some(collected)
}

fn encode_lower_hex_32(bytes: [u8; 32]) -> String {
    let mut out = String::with_capacity(64);
    for byte in bytes {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!("{byte:02x}"));
    }
    out
}
