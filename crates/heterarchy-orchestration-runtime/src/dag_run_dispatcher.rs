//! Runtime single-flight DAG-run turn dispatcher, `6/8` parent-slot headroom
//! scheduler, attempt-boundary lossless quota failover, and
//! `DAG_RUN_SETTLED_KIND = 6` outbox consumer bridge.
//!
//! # Concurrency & Lock-Discipline Invariants
//! 1. **Parent-Slot Headroom (`6/8`)**: Total concurrent `CLI` supervisions are
//!    bounded by [`DEFAULT_DAG_RUN_SUPERVISION_SLOTS`] (`8`), while spawning-capable
//!    parents (`Coordinator`, and `Worker`/`Helper` below `max_spawn_depth`) must
//!    additionally acquire [`MAX_SPAWNING_PARENT_SLOTS`] (`6`) before claiming a
//!    supervision slot. At least [`MIN_LEAF_HEADROOM_SLOTS`] (`2`) slots remain
//!    permanently available to leaf `Helper`s and `Verifier`s, preventing
//!    parent-child starvation deadlocks.
//! 2. **Lazy Just-Before-Spawn Snapshot Sealing**: While queued in `WakeQueued`,
//!    members hold no frozen [`AssignmentExecutionSnapshot`], allowing incoming
//!    `@mention` events to coalesce (`<= 32` events, `<= 64 KiB`) and
//!    allowing profile model updates. Only after slot acquisition does the
//!    dispatcher resolve the live `AgentProfile`, claim `(committed_seen_seq,
//!    inflight_target_seq]`, and commit the immutable snapshot.
//! 3. **Strict Lock Discipline**: `Mutex<OperationsCatalog>` and
//!    `Mutex<AgentProfileCatalog>` are never held simultaneously and are never
//!    held across `.await`, semaphore waits, process spawns, sleeps, or signals.

mod circuit_breaker;
pub mod context_pack;
mod dispatcher;
mod outbox_bridge;
mod quota_and_recovery;
mod runtime_facade;
#[cfg(test)]
mod tests;

use heterarchy_orchestration_operations::{
    DagRunError, DagRunMemberRecord, DagRunMemberState, DagRunRecord, DagRunRoleKind,
    MAX_DAG_RUN_SPAWN_DEPTH, OperationsError, SnapshotValidationError,
};
use heterarchy_orchestration_sessions::{AgentProfileError, AgentProfileId};
use thiserror::Error;
use uuid::Uuid;

use crate::execution_supervisor::ExecutionSupervisorError;

pub use circuit_breaker::{
    CircuitBreakerConfig, CircuitBreakerState, CircuitFailureOutcome, DEFAULT_CIRCUIT_COOLDOWN_MS,
    DEFAULT_MAX_CIRCUIT_COOLDOWN_MS, DEFAULT_SLIDING_WINDOW_MS,
    DEFAULT_TRANSIENT_FAILURE_THRESHOLD, FallbackSelectionContext, MAX_AUTO_SWITCHES_PER_TURN,
    ModelAutoFailoverReceipt, ProviderCircuitBreakerRegistry, ProviderFailureKind,
    ProviderFailureObservation, SelectedFallbackCandidate, classify_provider_failure,
    parse_retry_after_ms,
};
pub use context_pack::{
    AlexandriaBriefEntry, AlexandriaBriefSlice, AlexandriaDeliveryStatus, CodeGraphHopRelation,
    CodeGraphSignatureRecord, CodeGraphSlice, ContextPackDegradedReason, ContextPackDegradedSource,
    ContextPackError, DeliveredContextHash, MAX_ALEXANDRIA_BRIEF_BYTES, MAX_ALEXANDRIA_RECORDS,
    MAX_CODEGRAPH_SLICE_BYTES, MemberContextDeliveryLedger, RenderedMemberContextPack,
    TURN_CONTEXT_PACK_TIMEOUT, TURN_CONTEXT_PACK_TIMEOUT_MS, TurnContextPack,
    TurnContextPackStatus, assemble_local_turn_context_pack_bounded,
};
pub use dispatcher::{
    DagRunDispatchTurnRequest, DagRunDispatchedTurnOutcome, DagRunExitClassification,
    DagRunExitPolicy, DagRunRuntimeDispatcher, DagRunTurnDisposition, SnapshotCommittedHook,
    TurnHandoffDispatchHint, read_bounded_runner_diagnostic_output, read_bounded_runner_output,
};
pub use outbox_bridge::{
    AutonomyOutboxApplyReport, AutonomyOutboxBridge, AutonomyOutboxFactKind,
    AutonomySettlementOutboxFact, DagRunSettledFact, DagRunSettledProjectionReceipt,
};
pub use quota_and_recovery::{
    AutoFailoverAttemptOutcome, AutoFailoverEscalationReason, AutoFailoverPolicy,
    AutoFailoverReceiptHook, AutoModelFailoverCommand, DagRunBootRecoveryReport,
    DagRunModelSwitchOutcome, DagRunModelSwitchTarget, SwitchDagRunMemberModelCommand,
};
pub(crate) use runtime_facade::{
    HydratedStaffingProfile, RawTeamStaffingCandidate, hydrate_staffing_candidate,
};
pub use runtime_facade::{
    TeamDagRunMemberCandidate, TeamDagRunStaffingContext, TeamDagRunStaffingSnapshot,
};

/// Default total concurrent `CLI` executions supervised by [`DagRunRuntimeDispatcher`].
pub const DEFAULT_DAG_RUN_SUPERVISION_SLOTS: usize = 8;
/// Maximum slots simultaneously usable by spawning-capable parent members (`6/8`).
pub const MAX_SPAWNING_PARENT_SLOTS: usize = 6;
/// Minimum execution slots reserved exclusively for leaf `Helper`s, `Verifier`s, and `Monitor`s.
pub const MIN_LEAF_HEADROOM_SLOTS: usize =
    DEFAULT_DAG_RUN_SUPERVISION_SLOTS - MAX_SPAWNING_PARENT_SLOTS;
/// Default Unix exit code (`EX_TEMPFAIL = 75`) classified as provider quota/rate-limit exhaustion.
pub const DEFAULT_QUOTA_EXIT_CODE: i32 = 75;
/// Canonical Forge `effect_fact_outbox_entries.fact_kind` tag for `DagSettled` facts.
pub const DAG_SETTLED_KIND: i64 = 5;
/// Canonical Forge `effect_fact_outbox_entries.fact_kind` tag for `DagRunSettled` facts.
pub const DAG_RUN_SETTLED_KIND: i64 = 6;

/// Typed errors produced by [`DagRunRuntimeDispatcher`] and [`AutonomyOutboxBridge`].
#[derive(Debug, Error)]
pub enum DagRunDispatchError {
    #[error("operations catalog mutex is poisoned")]
    OperationsCatalogPoisoned,
    #[error("agent profile catalog mutex is poisoned")]
    ProfileCatalogPoisoned,
    #[error("in-flight member tracking mutex is poisoned")]
    InflightGuardPoisoned,
    #[error("dag run dispatch concurrency semaphore is closed")]
    SemaphoreClosed,
    #[error(
        "invalid dag run slot configuration (total_slots={total_slots}, parent_slots={parent_slots}): requires parent_slots in 1..={MAX_SPAWNING_PARENT_SLOTS} and total_slots > parent_slots"
    )]
    InvalidSlotConfiguration {
        total_slots: usize,
        parent_slots: usize,
    },
    #[error(
        "dag run member {member_id} in run {dag_run_id} already has a single-flight turn running"
    )]
    MemberAlreadyInFlight { dag_run_id: Uuid, member_id: Uuid },
    #[error("dag run member {member_id} is in state {state:?}, expected WakeQueued")]
    MemberNotWakeQueued {
        member_id: Uuid,
        state: DagRunMemberState,
    },
    #[error("agent profile {0} does not exist")]
    ProfileMissing(AgentProfileId),
    #[error("agent profile {0} is not Active")]
    ProfileInactive(AgentProfileId),
    #[error("unknown outbox fact_kind {0}")]
    UnsupportedOutboxFactKind(i64),
    #[error("outbox destination mismatch: expected {expected}, got {actual}")]
    OutboxDestinationMismatch { expected: Uuid, actual: Uuid },
    #[error(
        "non-monotonic dag run settled outbox sequence for migration {migration_id}: last={last_sequence}, got={got_sequence}"
    )]
    OutboxSequenceRegression {
        migration_id: Uuid,
        last_sequence: u64,
        got_sequence: u64,
    },
    #[error("dag run settled outbox digest does not match converged DAG run state")]
    OutboxDigestMismatch,
    #[error("forge dag run bridge error: {0}")]
    ForgeBridge(&'static str),
    #[error("snapshot validation failed: {0}")]
    SnapshotValidation(#[from] SnapshotValidationError),
    #[error("agent profile catalog error: {0}")]
    ProfileCatalog(#[from] AgentProfileError),
    #[error("dag run domain error: {0}")]
    DagRun(#[from] DagRunError),
    #[error("operations catalog error: {0}")]
    Operations(#[from] OperationsError),
    #[error("execution supervisor error: {0}")]
    Supervisor(#[from] ExecutionSupervisorError),
}

/// Returns `true` when `member` is capable of spawning child members in `run`
/// and therefore must acquire a bounded [`MAX_SPAWNING_PARENT_SLOTS`] permit
/// before claiming a supervision slot.
#[must_use]
pub fn member_requires_parent_spawner_slot(
    run: &DagRunRecord,
    member: &DagRunMemberRecord,
) -> bool {
    let effective_max_depth = run.max_spawn_depth().min(MAX_DAG_RUN_SPAWN_DEPTH);
    match member.role_kind() {
        DagRunRoleKind::Coordinator => true,
        DagRunRoleKind::Verifier
        | DagRunRoleKind::Monitor
        | DagRunRoleKind::Researcher
        | DagRunRoleKind::Reviewer
        | DagRunRoleKind::Synthesizer => false,
        DagRunRoleKind::Worker | DagRunRoleKind::Helper => {
            member.spawn_depth() < effective_max_depth
        }
    }
}
