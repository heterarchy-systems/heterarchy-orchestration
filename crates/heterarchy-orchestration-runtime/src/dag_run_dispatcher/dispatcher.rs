mod guards;
mod prompt;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use forge_domain::{ActivityId, AgentAssignmentId, WorkspaceId};
use heterarchy_orchestration_operations::dag_run::{
    DagRunConvergenceLoopSpec, DagRunConvergenceProjection, DagRunConvergenceRoundRecord,
    DagRunEdgePromptReceiptRecord, DagRunHandoffCriterion, DagRunStructuredHandoffPacket,
    MAX_SENDER_TURN_SUMMARY_BYTES, compute_prompt_sha256_hex,
};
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
use crate::dag_run_autonomous::model_catalog::active_model_catalog;
use crate::execution_supervisor::{
    CliExecutionContext, DagRunMcpServerSpec, ExecutionCancellation, ExecutionRunner,
    ExecutionSupervisor, ExecutionSupervisorError, LocalProcessRunner, SupervisionOutcome,
};
use crate::{CatalogHandle, OrchestrationRuntime};

use super::circuit_breaker::{
    ModelAutoFailoverReceipt, ProviderCircuitBreakerRegistry, ProviderFailureKind,
    ProviderFailureObservation, classify_provider_failure, parse_retry_after_ms,
};
use super::context_pack::{
    ContextPackError, MAX_ALEXANDRIA_BRIEF_BYTES, MAX_CODEGRAPH_SLICE_BYTES,
    MemberContextDeliveryLedger, TurnContextPack, clamp_utf8,
};
use super::quota_and_recovery::{
    AutoFailoverAttemptOutcome, AutoFailoverEscalationReason, AutoFailoverPolicy,
    AutoFailoverReceiptHook, AutoModelFailoverCommand, resolve_model_cooldown_seconds,
};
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

    /// Return the primary quota exit code configured on this policy.
    #[must_use]
    pub fn primary_quota_exit_code(&self) -> i32 {
        self.quota_exit_codes
            .iter()
            .next()
            .copied()
            .unwrap_or(DEFAULT_QUOTA_EXIT_CODE)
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
    pub mcp_servers: Vec<DagRunMcpServerSpec>,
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
    AutoFailedOver {
        member: DagRunMemberRecord,
        exit_code: Option<i32>,
        receipt: Box<ModelAutoFailoverReceipt>,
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
            | Self::AutoFailedOver { member, .. }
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
    pub auto_failover_escalation: Option<AutoFailoverEscalationReason>,
}

/// Optional callback invoked immediately after a `WakeQueued -> Working`
/// turn batch and [`AssignmentExecutionSnapshot`] are durably committed,
/// strictly before child process supervision blocks.
pub type SnapshotCommittedHook =
    Arc<dyn Fn(&DagRunClaimedTurnBatch, &AssignmentExecutionSnapshot) + Send + Sync>;

/// Per-turn structured handoff metadata registered by the autonomous driver
/// before dispatching a member turn so `#seq` prompt receipts record exact
/// round, attempt, write-file scope, and Reviewer/Verifier rejection feedback.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TurnHandoffDispatchHint {
    pub round_ordinal: u32,
    pub attempt_ordinal: u32,
    pub write_files: Vec<String>,
    pub rejection_feedback: Vec<String>,
}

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
    pub(super) circuit_breaker: Arc<ProviderCircuitBreakerRegistry>,
    auto_failover: Option<AutoFailoverPolicy>,
    pub(super) on_auto_failover: Option<AutoFailoverReceiptHook>,
    context_delivery: Arc<Mutex<MemberContextDeliveryLedger>>,
    handoff_hints: Arc<Mutex<BTreeMap<(Uuid, Uuid), TurnHandoffDispatchHint>>>,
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
            circuit_breaker: Arc::clone(&self.circuit_breaker),
            auto_failover: self.auto_failover.clone(),
            on_auto_failover: self.on_auto_failover.as_ref().map(Arc::clone),
            context_delivery: Arc::clone(&self.context_delivery),
            handoff_hints: Arc::clone(&self.handoff_hints),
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
            circuit_breaker: Arc::new(ProviderCircuitBreakerRegistry::default()),
            auto_failover: None,
            on_auto_failover: None,
            context_delivery: Arc::new(Mutex::new(MemberContextDeliveryLedger::new())),
            handoff_hints: Arc::new(Mutex::new(BTreeMap::new())),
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
            circuit_breaker: Arc::new(ProviderCircuitBreakerRegistry::default()),
            auto_failover: None,
            on_auto_failover: None,
            context_delivery: Arc::new(Mutex::new(MemberContextDeliveryLedger::new())),
            handoff_hints: Arc::new(Mutex::new(BTreeMap::new())),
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

    /// Register a validated `G3` [`TurnContextPack`] for `dag_run_id` so subsequent
    /// dispatched turns inject bounded CodeGraph/Alexandria context and deduplicate
    /// unchanged `(context_id, content_hash)` notes across Round 2+.
    ///
    /// # Errors
    /// Rejects context packs violating `G3` byte or record ceilings.
    pub fn register_turn_context_pack(
        &self,
        dag_run_id: Uuid,
        pack: TurnContextPack,
    ) -> Result<(), ContextPackError> {
        if let Ok(mut guard) = self.context_delivery.lock() {
            guard.register_run_pack(dag_run_id, pack)?;
        }
        Ok(())
    }

    /// Clear tracked context packs and member delivery history once `dag_run_id` finishes.
    pub fn clear_turn_context_pack(&self, dag_run_id: Uuid) {
        if let Ok(mut guard) = self.context_delivery.lock() {
            guard.clear_run(dag_run_id);
        }
        if let Ok(mut hints) = self.handoff_hints.lock() {
            hints.retain(|(run_id, _), _| *run_id != dag_run_id);
        }
    }

    /// Attach structured handoff metadata (`round_ordinal`, `attempt_ordinal`,
    /// `write_files`, `rejection_feedback`) to the next turn dispatched for
    /// `(dag_run_id, member_id)`.
    pub fn set_next_turn_handoff_hint(
        &self,
        dag_run_id: Uuid,
        member_id: Uuid,
        hint: TurnHandoffDispatchHint,
    ) {
        if let Ok(mut hints) = self.handoff_hints.lock() {
            hints.insert((dag_run_id, member_id), hint);
        }
    }

    /// Persist a DAG run's `G4` bounded convergence loop specification durably.
    ///
    /// # Errors
    /// Propagates lock poisoning or durable catalog validation/conflict errors.
    pub fn record_convergence_spec(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        spec: DagRunConvergenceLoopSpec,
        recorded_at_ms: i64,
    ) -> Result<DagRunConvergenceLoopSpec, DagRunDispatchError> {
        let mut catalog = self.lock_operations()?;
        catalog
            .record_dag_run_convergence_spec(workspace_id, dag_run_id, spec, recorded_at_ms)
            .map_err(Into::into)
    }

    /// Append one validated `G4` convergence round record durably.
    ///
    /// # Errors
    /// Propagates lock poisoning or durable catalog validation/monotonicity errors.
    pub fn record_convergence_round(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        record: DagRunConvergenceRoundRecord,
        recorded_at_ms: i64,
    ) -> Result<DagRunConvergenceRoundRecord, DagRunDispatchError> {
        let mut catalog = self.lock_operations()?;
        catalog
            .record_dag_run_convergence_round(workspace_id, dag_run_id, record, recorded_at_ms)
            .map_err(Into::into)
    }

    /// Load the workspace-scoped `G4` convergence projection (spec, rounds, `#seq` prompt receipts).
    ///
    /// # Errors
    /// Returns [`DagRunError::NotFound`] on unknown or foreign-workspace runs.
    pub fn load_convergence_projection(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<DagRunConvergenceProjection, DagRunDispatchError> {
        let mut catalog = self.lock_operations()?;
        catalog
            .load_dag_run_convergence_projection(workspace_id, dag_run_id)
            .map_err(Into::into)
    }

    /// Load one immutable `#seq` edge prompt lineage receipt scoped to `(workspace_id, dag_run_id)`.
    ///
    /// # Errors
    /// Returns [`DagRunError::NotFound`] on unknown/foreign runs or missing `#seq`.
    pub fn load_edge_prompt_receipt(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        event_seq: u64,
    ) -> Result<DagRunEdgePromptReceiptRecord, DagRunDispatchError> {
        let mut catalog = self.lock_operations()?;
        catalog
            .load_dag_run_edge_prompt_receipt(workspace_id, dag_run_id, event_seq)
            .map_err(Into::into)
    }

    /// Share a caller-owned [`ProviderCircuitBreakerRegistry`] across dispatchers/drivers.
    #[must_use]
    pub fn with_circuit_breaker(
        mut self,
        circuit_breaker: Arc<ProviderCircuitBreakerRegistry>,
    ) -> Self {
        self.circuit_breaker = circuit_breaker;
        self
    }

    /// Enable automatic attempt-boundary model failover on quota/rate-limit/circuit trips.
    #[must_use]
    pub fn with_auto_failover(mut self, policy: AutoFailoverPolicy) -> Self {
        self.auto_failover = Some(policy);
        self
    }

    /// Register a non-blocking callback invoked whenever automatic model failover succeeds.
    #[must_use]
    pub fn with_auto_failover_hook<F>(mut self, hook: F) -> Self
    where
        F: Fn(&ModelAutoFailoverReceipt) + Send + Sync + 'static,
    {
        self.on_auto_failover = Some(Arc::new(hook));
        self
    }

    #[must_use]
    pub const fn circuit_breaker(&self) -> &Arc<ProviderCircuitBreakerRegistry> {
        &self.circuit_breaker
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
        self.dispatch_member_turn_with_clean_exit_hook_and_failover(request, on_clean_exit, None)
            .await
    }

    /// Dispatch one `WakeQueued` DAG-run member turn with a clean-exit hook and an optional
    /// per-turn [`AutoFailoverPolicy`] override (used by autonomous DAG drivers to supply run-scoped
    /// `task_lane`, active `ModelCatalogStore`, and available CLI providers).
    ///
    /// # Errors
    /// Rejects duplicate in-flight turns, non-`WakeQueued` members, inactive/missing profiles,
    /// snapshot validation mismatches, spawn/supervision errors, clean-exit hook errors, or
    /// catalog failures.
    pub async fn dispatch_member_turn_with_clean_exit_hook_and_failover<F, Fut>(
        &self,
        request: DagRunDispatchTurnRequest,
        on_clean_exit: F,
        auto_failover_override: Option<AutoFailoverPolicy>,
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
                .execute_claimed_turn_owned(
                    request,
                    guards,
                    cancellation,
                    on_clean_exit,
                    auto_failover_override,
                )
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
        auto_failover_override: Option<AutoFailoverPolicy>,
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
        let rendered_context_pack = self.context_delivery.lock().ok().and_then(|mut ledger| {
            ledger.render_registered_for_member(
                request.dag_run_id,
                request.member_id,
                MAX_CODEGRAPH_SLICE_BYTES + MAX_ALEXANDRIA_BRIEF_BYTES + 1_024,
            )
        });
        let handoff_hint = self
            .handoff_hints
            .lock()
            .ok()
            .and_then(|mut hints| hints.remove(&(request.dag_run_id, request.member_id)));
        let supervision_result = match build_dag_run_execution_context(
            &request,
            &claimed_batch,
            Some(&turn_policy),
            rendered_context_pack
                .as_ref()
                .map(|rendered| rendered.rendered_markdown.as_str()),
            self.orchestration_backend_addr,
            self.worker_bearer_file.as_deref(),
        ) {
            Ok((context, assembled_cli_prompt)) => {
                self.record_dispatched_edge_prompt_receipt(
                    &request,
                    &claimed_batch,
                    &turn_policy,
                    handoff_hint.as_ref(),
                    rendered_context_pack.as_ref().map(|r| r.pack_id.as_str()),
                    &assembled_cli_prompt,
                );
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
        let (supervision, disposition, auto_failover_escalation) = self.finalize_supervised_turn(
            &request,
            &committed_snapshot,
            supervision_result,
            requeue_on_cancel,
            auto_failover_override.as_ref(),
        )?;
        working_guard.disarm();
        drop(guards);

        Ok(DagRunDispatchedTurnOutcome {
            claimed_batch,
            committed_snapshot,
            supervision,
            disposition,
            used_parent_spawner_slot: needs_parent_slot,
            auto_failover_escalation,
        })
    }

    fn record_dispatched_edge_prompt_receipt(
        &self,
        request: &DagRunDispatchTurnRequest,
        claimed_batch: &DagRunClaimedTurnBatch,
        turn_policy: &self::prompt::DagRunTurnPolicyContext,
        handoff_hint: Option<&TurnHandoffDispatchHint>,
        context_pack_id: Option<&str>,
        assembled_cli_prompt: &str,
    ) {
        if assembled_cli_prompt.trim().is_empty() {
            return;
        }
        let to_node_id = claimed_batch.member().roster_name().to_owned();
        let trigger_event = select_triggering_event_for_member(claimed_batch.events(), &to_node_id);
        let event_seq = trigger_event.map_or_else(
            || claimed_batch.inflight_target_seq(),
            DagRunEventRecord::seq,
        );
        if event_seq == 0 {
            return;
        }
        let from_node_id = trigger_event
            .map_or("system", DagRunEventRecord::author_name)
            .to_owned();
        let raw_summary = trigger_event.map_or("", DagRunEventRecord::body);
        let sender_turn_summary = clamp_utf8(raw_summary, MAX_SENDER_TURN_SUMMARY_BYTES).to_owned();
        let member_attempt = u32::try_from(claimed_batch.member().attempt_epoch().max(1))
            .unwrap_or(1)
            .min(64);
        let round_ordinal = handoff_hint.map_or(1, |h| h.round_ordinal.max(1)).min(64);
        let attempt_ordinal = handoff_hint
            .map_or(member_attempt, |h| h.attempt_ordinal.max(1))
            .min(64);
        let acceptance_criteria: Vec<DagRunHandoffCriterion> = turn_policy
            .acceptance_criteria
            .iter()
            .take(32)
            .map(|(id, text)| DagRunHandoffCriterion {
                id: id.clone(),
                text: text.clone(),
            })
            .collect();
        let context_pack_ids = context_pack_id
            .map(|id| vec![id.to_owned()])
            .unwrap_or_default();
        let receipt = DagRunEdgePromptReceiptRecord {
            event_seq,
            from_node_id,
            to_node_id,
            sender_turn_summary,
            structured_handoff_packet: DagRunStructuredHandoffPacket {
                write_files: handoff_hint
                    .map(|h| h.write_files.clone())
                    .unwrap_or_default(),
                acceptance_criteria,
                rejection_feedback: handoff_hint
                    .map(|h| h.rejection_feedback.clone())
                    .unwrap_or_default(),
                context_pack_ids,
            },
            assembled_cli_prompt: assembled_cli_prompt.to_owned(),
            dispatched_prompt_sha256: compute_prompt_sha256_hex(assembled_cli_prompt),
            round_ordinal,
            attempt_ordinal,
        };
        if let Ok(mut catalog) = self.lock_operations() {
            let _ = catalog.record_dag_run_edge_prompt_receipt(
                request.workspace_id,
                request.dag_run_id,
                receipt,
                request.dispatched_at_ms.max(0),
            );
        }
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

    fn inspect_post_turn_failure(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        outcome: &SupervisionOutcome,
        observed_at_ms: i64,
        requeue_on_cancel: bool,
        auto_failover: Option<&AutoFailoverPolicy>,
    ) -> PostTurnFailureContext {
        if requeue_on_cancel {
            return PostTurnFailureContext::none();
        }
        let (exit_code, timed_out) = match outcome {
            SupervisionOutcome::Unknown {
                reason: LaunchUnknownReason::ExecutionTimedOut,
                ..
            }
            | SupervisionOutcome::TimedOut { .. } => (None, true),
            SupervisionOutcome::Exited { exit_code, .. }
                if *exit_code != 0
                    && self.exit_policy.classify_exit_code(*exit_code)
                        != DagRunExitClassification::FatalStop =>
            {
                (Some(*exit_code), false)
            }
            SupervisionOutcome::Exited { .. } | SupervisionOutcome::Unknown { .. } => {
                return PostTurnFailureContext::none();
            }
        };

        let captured_output = read_bounded_runner_diagnostic_output(
            self.supervisor.runner(),
            snapshot.snapshot_id(),
            snapshot.attempt_key(),
        );
        let failure_signal = if let Some(code) = exit_code
            && self.exit_policy.classify_exit_code(code) == DagRunExitClassification::QuotaExhausted
        {
            Some((
                ProviderFailureKind::QuotaExhausted,
                captured_output.as_deref().and_then(parse_retry_after_ms),
            ))
        } else {
            classify_provider_failure(
                exit_code,
                self.exit_policy.primary_quota_exit_code(),
                None,
                captured_output.as_deref(),
                timed_out,
            )
        };
        let promote_to_quota_failover = match failure_signal {
            Some((ProviderFailureKind::QuotaExhausted | ProviderFailureKind::RateLimited, _)) => {
                true
            }
            Some((kind, _)) if auto_failover.is_some() => {
                self.circuit_breaker.would_trip_on_failure(
                    snapshot.resolved_engine(),
                    snapshot.resolved_model(),
                    kind,
                    observed_at_ms,
                )
            }
            _ => false,
        };
        PostTurnFailureContext {
            captured_output,
            failure_signal,
            promote_to_quota_failover,
        }
    }

    fn finalize_supervised_turn(
        &self,
        request: &DagRunDispatchTurnRequest,
        snapshot: &AssignmentExecutionSnapshot,
        supervision_result: Result<SupervisionOutcome, ExecutionSupervisorError>,
        requeue_on_cancel: bool,
        auto_failover_override: Option<&AutoFailoverPolicy>,
    ) -> Result<
        (
            SupervisionOutcome,
            DagRunTurnDisposition,
            Option<AutoFailoverEscalationReason>,
        ),
        DagRunDispatchError,
    > {
        let effective_auto_failover = auto_failover_override.or(self.auto_failover.as_ref());
        match supervision_result {
            Ok(outcome) => {
                let observed_at_ms = outcome
                    .ledger()
                    .updated_at_ms()
                    .max(request.dispatched_at_ms);
                let failure_ctx = self.inspect_post_turn_failure(
                    snapshot,
                    &outcome,
                    observed_at_ms,
                    requeue_on_cancel,
                    effective_auto_failover,
                );
                let disposition = {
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
                            None,
                        ));
                    }
                    self.apply_outcome_to_catalog(
                        &mut catalog,
                        request,
                        snapshot.snapshot_id(),
                        &outcome,
                        observed_at_ms,
                        requeue_on_cancel,
                        failure_ctx.promote_to_quota_failover,
                    )?
                };
                let (finalized, escalation) = self.apply_post_turn_circuit_and_failover(
                    request,
                    snapshot,
                    disposition,
                    observed_at_ms,
                    &failure_ctx,
                    effective_auto_failover,
                )?;
                Ok((outcome, finalized, escalation))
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

    fn record_member_turn_failure(
        catalog: &mut OperationsCatalog,
        request: &DagRunDispatchTurnRequest,
        snapshot_id: Uuid,
        disposition: DagRunTurnFailureDisposition,
        consume_turn: bool,
        observed_at_ms: i64,
    ) -> Result<DagRunMemberRecord, DagRunDispatchError> {
        Ok(
            catalog.fail_or_suspend_dag_run_member_turn(FailOrSuspendDagRunTurnCommand {
                workspace_id: request.workspace_id,
                dag_run_id: request.dag_run_id,
                member_id: request.member_id,
                expected_snapshot_id: snapshot_id,
                disposition,
                consume_turn,
                observed_at_ms,
            })?,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_outcome_to_catalog(
        &self,
        catalog: &mut OperationsCatalog,
        request: &DagRunDispatchTurnRequest,
        snapshot_id: Uuid,
        outcome: &SupervisionOutcome,
        observed_at_ms: i64,
        requeue_on_cancel: bool,
        promote_to_quota_failover: bool,
    ) -> Result<DagRunTurnDisposition, DagRunDispatchError> {
        if let SupervisionOutcome::Exited { exit_code, .. } = outcome {
            return self.apply_exited_outcome_to_catalog(
                catalog,
                request,
                snapshot_id,
                *exit_code,
                observed_at_ms,
                requeue_on_cancel,
                promote_to_quota_failover,
            );
        }
        if !requeue_on_cancel
            && promote_to_quota_failover
            && matches!(
                outcome,
                SupervisionOutcome::TimedOut { .. }
                    | SupervisionOutcome::Unknown {
                        reason: LaunchUnknownReason::ExecutionTimedOut,
                        ..
                    }
            )
        {
            let member = Self::record_member_turn_failure(
                catalog,
                request,
                snapshot_id,
                DagRunTurnFailureDisposition::QuotaExceeded,
                false,
                observed_at_ms,
            )?;
            return Ok(DagRunTurnDisposition::SuspendedQuota {
                member,
                exit_code: self.exit_policy.primary_quota_exit_code(),
            });
        }
        match outcome {
            SupervisionOutcome::TimedOut { .. } => {
                let member = Self::record_member_turn_failure(
                    catalog,
                    request,
                    snapshot_id,
                    DagRunTurnFailureDisposition::TransientRetry,
                    true,
                    observed_at_ms,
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
                let member = Self::record_member_turn_failure(
                    catalog,
                    request,
                    snapshot_id,
                    disposition,
                    false,
                    observed_at_ms,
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
            SupervisionOutcome::Exited { .. } => unreachable!("handled above"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_exited_outcome_to_catalog(
        &self,
        catalog: &mut OperationsCatalog,
        request: &DagRunDispatchTurnRequest,
        snapshot_id: Uuid,
        exit_code: i32,
        observed_at_ms: i64,
        requeue_on_cancel: bool,
        promote_to_quota_failover: bool,
    ) -> Result<DagRunTurnDisposition, DagRunDispatchError> {
        let classification = self.exit_policy.classify_exit_code(exit_code);
        if requeue_on_cancel && classification != DagRunExitClassification::CleanSuccess {
            let member = Self::record_member_turn_failure(
                catalog,
                request,
                snapshot_id,
                DagRunTurnFailureDisposition::TransientRetry,
                false,
                observed_at_ms,
            )?;
            return Ok(DagRunTurnDisposition::TransientFailed {
                member,
                exit_code: Some(exit_code),
                timed_out: false,
            });
        }
        if matches!(classification, DagRunExitClassification::TransientCrash)
            && promote_to_quota_failover
        {
            let member = Self::record_member_turn_failure(
                catalog,
                request,
                snapshot_id,
                DagRunTurnFailureDisposition::QuotaExceeded,
                false,
                observed_at_ms,
            )?;
            return Ok(DagRunTurnDisposition::SuspendedQuota { member, exit_code });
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
                let member = Self::record_member_turn_failure(
                    catalog,
                    request,
                    snapshot_id,
                    DagRunTurnFailureDisposition::QuotaExceeded,
                    false,
                    observed_at_ms,
                )?;
                Ok(DagRunTurnDisposition::SuspendedQuota { member, exit_code })
            }
            DagRunExitClassification::FatalStop => {
                let member = Self::record_member_turn_failure(
                    catalog,
                    request,
                    snapshot_id,
                    DagRunTurnFailureDisposition::Stopped,
                    true,
                    observed_at_ms,
                )?;
                Ok(DagRunTurnDisposition::Stopped {
                    member,
                    exit_code: Some(exit_code),
                })
            }
            DagRunExitClassification::TransientCrash => {
                let member = Self::record_member_turn_failure(
                    catalog,
                    request,
                    snapshot_id,
                    DagRunTurnFailureDisposition::TransientRetry,
                    true,
                    observed_at_ms,
                )?;
                Ok(DagRunTurnDisposition::TransientFailed {
                    member,
                    exit_code: Some(exit_code),
                    timed_out: false,
                })
            }
        }
    }

    fn try_auto_failover_after_quota(
        &self,
        request: &DagRunDispatchTurnRequest,
        exit_code: i32,
        observed_at_ms: i64,
        failure_ctx: &PostTurnFailureContext,
        policy: &AutoFailoverPolicy,
    ) -> Result<AutoFailoverAttemptOutcome, DagRunDispatchError> {
        let (failure_kind, retry_after_ms) = failure_ctx
            .failure_signal
            .or_else(|| {
                classify_provider_failure(
                    Some(exit_code),
                    self.exit_policy.primary_quota_exit_code(),
                    None,
                    failure_ctx.captured_output.as_deref(),
                    false,
                )
            })
            .unwrap_or((ProviderFailureKind::QuotaExhausted, None));

        self.attempt_auto_model_failover(&AutoModelFailoverCommand {
            workspace_id: request.workspace_id,
            dag_run_id: request.dag_run_id,
            member_id: request.member_id,
            failure_kind,
            retry_after_ms,
            task_lane: policy.task_lane,
            available_providers: policy.available_providers.clone(),
            catalog_override: policy.catalog_override.clone(),
            max_auto_switches_per_turn: policy.max_auto_switches_per_turn,
            observed_at_ms,
        })
    }

    fn record_transient_provider_failure(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        observed_at_ms: i64,
        failure_signal: (ProviderFailureKind, Option<i64>),
        effective_auto_failover: Option<&AutoFailoverPolicy>,
    ) {
        let (failure_kind, retry_after_ms) = failure_signal;
        let catalog = effective_auto_failover
            .and_then(|policy| policy.catalog_override.clone())
            .unwrap_or_else(active_model_catalog);
        let task_lane = effective_auto_failover.and_then(|policy| policy.task_lane);
        let model_cooldown_seconds = resolve_model_cooldown_seconds(
            &catalog,
            snapshot.resolved_model(),
            snapshot.resolved_engine(),
            task_lane,
        );
        let _ = self
            .circuit_breaker
            .record_failure(&ProviderFailureObservation {
                provider: snapshot.resolved_engine(),
                model_id: snapshot.resolved_model().to_owned(),
                kind: failure_kind,
                retry_after_ms,
                model_cooldown_seconds,
                observed_at_ms,
            });
    }

    fn apply_post_turn_circuit_and_failover(
        &self,
        request: &DagRunDispatchTurnRequest,
        snapshot: &AssignmentExecutionSnapshot,
        disposition: DagRunTurnDisposition,
        observed_at_ms: i64,
        failure_ctx: &PostTurnFailureContext,
        effective_auto_failover: Option<&AutoFailoverPolicy>,
    ) -> Result<(DagRunTurnDisposition, Option<AutoFailoverEscalationReason>), DagRunDispatchError>
    {
        match disposition {
            DagRunTurnDisposition::Completed {
                ref member,
                exit_code: 0,
            } => {
                self.circuit_breaker
                    .record_success(snapshot.resolved_engine(), snapshot.resolved_model());
                self.circuit_breaker.record_turn_settled(
                    request.dag_run_id,
                    request.member_id,
                    member.committed_seen_seq(),
                );
                Ok((disposition, None))
            }
            DagRunTurnDisposition::SuspendedQuota { member, exit_code } => {
                let Some(policy) = effective_auto_failover else {
                    return Ok((
                        DagRunTurnDisposition::SuspendedQuota { member, exit_code },
                        None,
                    ));
                };
                match self.try_auto_failover_after_quota(
                    request,
                    exit_code,
                    observed_at_ms,
                    failure_ctx,
                    policy,
                )? {
                    AutoFailoverAttemptOutcome::Switched {
                        switch_outcome,
                        receipt,
                    } => Ok((
                        DagRunTurnDisposition::AutoFailedOver {
                            member: switch_outcome.member,
                            exit_code: Some(exit_code),
                            receipt,
                        },
                        None,
                    )),
                    AutoFailoverAttemptOutcome::EscalatedToSuspendedQuota { member, reason } => {
                        Ok((
                            DagRunTurnDisposition::SuspendedQuota {
                                member: *member,
                                exit_code,
                            },
                            Some(reason),
                        ))
                    }
                }
            }
            DagRunTurnDisposition::TransientFailed {
                member,
                exit_code,
                timed_out,
            } => {
                if let Some(failure_signal) = failure_ctx.failure_signal {
                    self.record_transient_provider_failure(
                        snapshot,
                        observed_at_ms,
                        failure_signal,
                        effective_auto_failover,
                    );
                }
                Ok((
                    DagRunTurnDisposition::TransientFailed {
                        member,
                        exit_code,
                        timed_out,
                    },
                    None,
                ))
            }
            other => Ok((other, None)),
        }
    }
}

struct PostTurnFailureContext {
    captured_output: Option<String>,
    failure_signal: Option<(ProviderFailureKind, Option<i64>)>,
    promote_to_quota_failover: bool,
}

impl PostTurnFailureContext {
    const fn none() -> Self {
        Self {
            captured_output: None,
            failure_signal: None,
            promote_to_quota_failover: false,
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
        DagRunRoleKind::Researcher => candidate == DagRunRoleKind::Coordinator,
        DagRunRoleKind::Coordinator => matches!(
            candidate,
            DagRunRoleKind::Researcher
                | DagRunRoleKind::Worker
                | DagRunRoleKind::Helper
                | DagRunRoleKind::Reviewer
                | DagRunRoleKind::Verifier
        ),
        DagRunRoleKind::Worker | DagRunRoleKind::Helper => {
            matches!(
                candidate,
                DagRunRoleKind::Coordinator | DagRunRoleKind::Researcher
            )
        }
        DagRunRoleKind::Reviewer => matches!(
            candidate,
            DagRunRoleKind::Coordinator
                | DagRunRoleKind::Researcher
                | DagRunRoleKind::Worker
                | DagRunRoleKind::Helper
        ),
        DagRunRoleKind::Verifier => matches!(
            candidate,
            DagRunRoleKind::Coordinator
                | DagRunRoleKind::Researcher
                | DagRunRoleKind::Worker
                | DagRunRoleKind::Helper
                | DagRunRoleKind::Reviewer
        ),
        DagRunRoleKind::Synthesizer => matches!(
            candidate,
            DagRunRoleKind::Coordinator
                | DagRunRoleKind::Researcher
                | DagRunRoleKind::Worker
                | DagRunRoleKind::Helper
                | DagRunRoleKind::Reviewer
                | DagRunRoleKind::Verifier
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

/// Read bounded raw captured stdout/stderr text for one execution snapshot via [`ExecutionRunner`].
#[must_use]
pub fn read_bounded_runner_output<R: ExecutionRunner>(
    runner: &R,
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
) -> Option<String> {
    read_runner_chunks(runner, snapshot_id, attempt_key, false)
}

/// Read bounded stdout + stderr diagnostic text for failure/rate-limit classification (`S1`).
#[must_use]
pub fn read_bounded_runner_diagnostic_output<R: ExecutionRunner>(
    runner: &R,
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
) -> Option<String> {
    read_runner_chunks(runner, snapshot_id, attempt_key, true)
}

fn read_runner_chunks<R: ExecutionRunner>(
    runner: &R,
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
    include_diagnostics: bool,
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
        if include_diagnostics && !chunk.diagnostic_text().is_empty() {
            if !collected.is_empty() && !collected.ends_with('\n') {
                collected.push('\n');
            }
            collected.push_str(chunk.diagnostic_text());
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

fn select_triggering_event_for_member<'a>(
    events: &'a [DagRunEventRecord],
    roster_name: &str,
) -> Option<&'a DagRunEventRecord> {
    let direct_target = format!("@{roster_name}");
    events
        .iter()
        .rev()
        .find(|ev| {
            ev.body().lines().next().is_some_and(|first| {
                first.split_whitespace().any(|tok| {
                    tok.trim_end_matches([':', ',', ';'])
                        .eq_ignore_ascii_case(&direct_target)
                })
            })
        })
        .or_else(|| {
            events.iter().rev().find(|ev| {
                ev.body().lines().next().is_some_and(|first| {
                    first.split_whitespace().any(|tok| {
                        tok.trim_end_matches([':', ',', ';'])
                            .eq_ignore_ascii_case("@all")
                    })
                })
            })
        })
        .or_else(|| events.last())
}
