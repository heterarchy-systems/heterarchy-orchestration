//! DAG-run execution substrate: durable run lifecycle, flat `(dag_run_id, seq)`
//! structured event log, two-phase member watermarks, and lineage-separated
//! adversarial verifier panels.

mod acceptance;
mod codecs;
mod convergence;
mod convergence_ledger;
mod events;
mod members_and_turns;
mod organization;
mod runs;
pub(crate) mod schema;
mod sql;
mod types;
mod verifier_panel;

#[cfg(test)]
mod tests;

use std::fmt;
use std::str::FromStr;

use forge_domain::{AuthenticatedPrincipal, DagNodeId, DagRevisionNumber, GoalId, WorkspaceId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::sqlite_codecs::principal_is_valid;
use crate::{ExecutionAuthorIdentity, OperationsError};

pub use acceptance::{
    ACCEPTANCE_ATTEMPT_TOKEN_LEN, AcceptanceCriterionError, DagRunAcceptanceCriterion,
    DagRunAcceptanceCriterionRecord, DagRunAcceptanceCriterionSource,
    DagRunAcceptanceCriterionState, DagRunAcceptanceDeclaration, DagRunCriterionObservationInput,
    DagRunCriterionObservationRecord, DagRunCriterionStatus, DagRunCriterionVerdict,
    DeclareDagRunAcceptanceCriteriaCommand, MAX_ACCEPTANCE_CRITERION_ID_BYTES,
    MAX_ACCEPTANCE_CRITERION_TEXT_CHARS, MAX_CRITERION_EVIDENCE_BYTES,
    MAX_DAG_RUN_ACCEPTANCE_CRITERIA, RecordDagRunCriterionObservationsCommand,
    bound_criterion_evidence, combine_criterion_statuses, is_valid_acceptance_criterion_id,
    validate_acceptance_criteria_list,
};
pub use convergence::OrphanExecutionSweepReport;
pub use convergence_ledger::{
    DagRunCircuitTrippedKind, DagRunConvergenceLoopSpec, DagRunConvergenceProjection,
    DagRunConvergenceRoundRecord, DagRunEdgePromptReceiptRecord, DagRunHandoffCriterion,
    DagRunReviewerVerdict, DagRunStructuredHandoffPacket, DagRunVerifierOutcome,
    MAX_ASSEMBLED_CLI_PROMPT_BYTES, MAX_CONVERGENCE_LOOP_ROUNDS,
    MAX_CONVERGENCE_REJECTION_SUMMARY_BYTES, MAX_CONVERGENCE_ROUNDS_STORED,
    MAX_EDGE_PROMPT_RECEIPTS_STORED, MAX_SENDER_TURN_SUMMARY_BYTES, compute_prompt_sha256_hex,
};
pub use organization::{
    BindDagRunOrganizationCommand, DagRunOrganizationBindingRecord, DagRunWorkCreditAwardOutcome,
};
pub use types::{
    AddDagRunMemberCommand, ClaimDagRunTurnCommand, CompleteDagRunTurnCommand, CreateDagRunCommand,
    DagRunClaimedTurnBatch, DagRunEventAuthor, DagRunEventAuthorKind, DagRunEventRecord,
    DagRunEventsPage, DagRunMemberRecord, DagRunMemberState, DagRunRecord, DagRunRoleKind,
    DagRunSnapshot, DagRunState, DagRunTurnFailureDisposition, DagRunTurnOutput,
    DagRunWorkspaceMode, FailOrSuspendDagRunTurnCommand, ForgeDagRunCreatePreflight,
    ForgeDagRunCreateSpec, KillDagRunMemberCommand, PostDagRunEventCommand, PostDagRunEventOutcome,
    ReadDagRunEventsQuery, RecordDagRunConvergenceCommand, SettleDagRunCommand,
    SwitchDagRunMemberProfileCommand,
};
pub use verifier_panel::{
    CreateDagRunVerificationPanelCommand, DagRunConvergenceGateOutcome, DagRunPanelSeatKind,
    DagRunPanelSeatRecord, DagRunVerdictRecord, DagRunVerificationPanelRecord,
    RecordDagRunVerdictCommand,
};

/// Maximum spawn depth allowed for nested DAG-run helpers (`0..=4`).
pub const MAX_DAG_RUN_SPAWN_DEPTH: u8 = 4;
/// Default and standard logical agent cap for a workspace DAG-run team configuration (`12`).
pub const DEFAULT_DAG_RUN_MAX_MEMBERS: u32 = 12;
/// Hard cap on logical agents in a workspace DAG-run team configuration (`20`).
pub const MAX_DAG_RUN_MEMBERS: usize =
    heterarchy_orchestration_policy::organization_governance::MAX_DAG_RUN_MEMBERS;
/// Maximum active members permitted in a single DAG-run storage table (`256`).
pub const MAX_DAG_RUN_MEMBERS_PER_RUN: usize = 256;
/// Maximum UTF-8 byte length of a DAG-run title.
pub const MAX_DAG_RUN_TITLE_BYTES: usize = 256;
/// Maximum UTF-8 byte length of a DAG-run member `roster_name`.
pub const MAX_DAG_RUN_ROSTER_NAME_BYTES: usize = 128;
/// Maximum events coalesced into a single turn claim snapshot batch.
pub const MAX_SNAPSHOT_COALESCED_EVENTS: usize = 32;
/// Maximum cumulative event body bytes coalesced into a single turn claim snapshot batch (`64 KiB`).
pub const MAX_SNAPSHOT_COALESCED_BYTES: usize = 64 * 1024;
/// Maximum events returned per incremental event read page.
pub const MAX_DAG_RUN_EVENTS_PAGE_SIZE: usize = 128;
/// Maximum total turns budget configurable on a DAG run.
pub const MAX_DAG_RUN_TOTAL_TURNS: u64 = 100_000;
/// Maximum verifier quorum configurable on a panel or run.
pub const MAX_DAG_RUN_VERIFIER_QUORUM: u32 = 16;
/// Maximum rationale bytes for a DAG-run verifier verdict.
pub const MAX_DAG_RUN_VERDICT_RATIONALE_BYTES: usize = 8_192;

/// Derive the canonical `(goal_id, dag_revision, node_id)` execution-snapshot
/// scope for member attempts belonging to `dag_run_id`.
#[must_use]
pub const fn execution_snapshot_scope_for_dag_run(
    dag_run_id: Uuid,
) -> (GoalId, DagRevisionNumber, DagNodeId) {
    (
        GoalId::from_uuid(dag_run_id),
        DagRevisionNumber::INITIAL,
        DagNodeId::from_uuid(dag_run_id),
    )
}

/// Compute the required independent Verifier quorum (`ceil(authors / 4).max(1)`)
/// for `active_authors` Author (`Worker` / `Helper`) members (1 Verifier per 2–4 Authors).
#[must_use]
pub const fn required_verifier_quorum_for_authors(active_authors: usize) -> u32 {
    let q =
        heterarchy_orchestration_policy::organization_governance::required_dag_run_verifier_quorum(
            active_authors,
        );
    if q > MAX_DAG_RUN_VERIFIER_QUORUM as usize {
        MAX_DAG_RUN_VERIFIER_QUORUM
    } else {
        #[allow(clippy::cast_possible_truncation)]
        let bounded = q as u32;
        if bounded == 0 { 1 } else { bounded }
    }
}

/// Fail-closed domain and persistence errors returned by DAG-run operations.
#[derive(Debug, thiserror::Error)]
pub enum DagRunError {
    #[error("self-review or Sybil lineage violation: {reason}")]
    SybilLineageViolation { reason: &'static str },
    #[error("DAG-run Verifier members must use Inherit workspace mode")]
    VerifierMustInherit,
    #[error("DAG-run read-only role {role:?} must use Inherit workspace mode")]
    ReadOnlyRoleMustInherit { role: DagRunRoleKind },
    #[error("workers and helpers may only spawn Helper members, never Verifier or Coordinator")]
    WorkerVerifierSpawnForbidden,
    #[error("DAG-run spawn depth {depth} exceeds maximum {max_depth}")]
    SpawnDepthExceeded { depth: u8, max_depth: u8 },
    #[error("DAG-run active member count {current} has reached max_members {max_members}")]
    MaxMembersExceeded { current: usize, max_members: usize },
    #[error("DAG-run member model '{model}' is forbidden by excluded_models policy")]
    ExcludedModelForbidden { model: String },
    #[error("DAG-run member model could not be resolved while excluded_models policy is active")]
    ExcludedModelUnresolved,
    #[error("DAG-run total turn budget exhausted ({used}/{max_turns})")]
    TurnBudgetExceeded { used: u64, max_turns: u64 },
    #[error("converged_diff_digest does not match accepted DAG-run verifier verdict digest")]
    VerdictDiffDigestMismatch,
    #[error("DAG-run convergence gate requires quorum of Accepted independent verdicts")]
    ReviewNotAccepted,
    #[error("invalid DAG-run state transition: {0}")]
    InvalidStateTransition(&'static str),
    #[error("DAG-run entity not found: {0}")]
    NotFound(&'static str),
    #[error(transparent)]
    Operations(#[from] OperationsError),
}

/// Validated lowercase hexadecimal Git commit OID (`40..=64` ASCII hex characters).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DagRunCommitOid(String);

impl DagRunCommitOid {
    /// Validate and canonicalize a Git commit OID hex string (`40..=64` ASCII hex chars).
    ///
    /// # Errors
    /// Rejects non-hex strings or lengths outside `40..=64`.
    pub fn new(raw: impl Into<String>) -> Result<Self, OperationsError> {
        let value = raw.into();
        let trimmed = value.trim();
        if !(40..=64).contains(&trimmed.len())
            || !trimmed.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(OperationsError::Bounds("dag_run commit oid"));
        }
        Ok(Self(trimmed.to_ascii_lowercase()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn into_inner(self) -> String {
        self.0
    }
}

impl fmt::Display for DagRunCommitOid {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for DagRunCommitOid {
    type Err = OperationsError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Self::new(raw)
    }
}

/// Complete three-axis identity of a DAG-run member (`AgentProfileId`, `participant_id`, `AuthenticatedPrincipal`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DagRunMemberIdentity {
    profile_id: AgentProfileId,
    participant_id: Uuid,
    principal: AuthenticatedPrincipal,
}

impl DagRunMemberIdentity {
    /// Construct a validated three-axis [`DagRunMemberIdentity`].
    ///
    /// # Errors
    /// Rejects nil `profile_id`, nil `participant_id`, or nil token/grant principals.
    pub fn new(
        profile_id: AgentProfileId,
        participant_id: Uuid,
        principal: AuthenticatedPrincipal,
    ) -> Result<Self, OperationsError> {
        let identity = Self {
            profile_id,
            participant_id,
            principal,
        };
        identity.validate()?;
        Ok(identity)
    }

    #[must_use]
    pub const fn profile_id(&self) -> AgentProfileId {
        self.profile_id
    }

    #[must_use]
    pub const fn participant_id(&self) -> Uuid {
        self.participant_id
    }

    pub const fn principal(&self) -> AuthenticatedPrincipal {
        self.principal
    }

    pub(super) fn validate(&self) -> Result<(), OperationsError> {
        if self.profile_id.into_uuid().is_nil()
            || self.participant_id.is_nil()
            || !principal_is_valid(self.principal)
        {
            return Err(OperationsError::Bounds("dag_run member identity"));
        }
        Ok(())
    }
}

impl From<ExecutionAuthorIdentity> for DagRunMemberIdentity {
    fn from(value: ExecutionAuthorIdentity) -> Self {
        Self {
            profile_id: value.profile_id(),
            participant_id: value.participant_id(),
            principal: value.principal(),
        }
    }
}

pub(super) fn validate_non_nil_uuid(
    value: Uuid,
    label: &'static str,
) -> Result<(), OperationsError> {
    if value.is_nil() {
        return Err(OperationsError::Bounds(label));
    }
    Ok(())
}

pub(super) fn validate_workspace_id(value: WorkspaceId) -> Result<(), OperationsError> {
    validate_non_nil_uuid(value.into_uuid(), "dag_run workspace_id")
}

pub(super) fn validate_non_zero_digest(
    digest: [u8; 32],
    label: &'static str,
) -> Result<(), OperationsError> {
    if digest == [0_u8; 32] {
        return Err(OperationsError::Bounds(label));
    }
    Ok(())
}

fn validate_identifier(
    raw: &str,
    max_bytes: usize,
    label: &'static str,
) -> Result<(), OperationsError> {
    if raw.is_empty() || raw.len() > max_bytes {
        return Err(OperationsError::Bounds(label));
    }
    let mut bytes = raw.bytes();
    let Some(first) = bytes.next() else {
        return Err(OperationsError::Bounds(label));
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(OperationsError::Bounds(label));
    }
    if !bytes.all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
    }) {
        return Err(OperationsError::Bounds(label));
    }
    Ok(())
}

pub(super) fn validate_roster_name(raw: &str) -> Result<(), OperationsError> {
    validate_identifier(raw, MAX_DAG_RUN_ROSTER_NAME_BYTES, "dag_run roster_name")?;
    if raw == "all" {
        return Err(OperationsError::Conflict(
            "dag_run roster_name 'all' is reserved",
        ));
    }
    Ok(())
}

pub(super) fn validate_title(raw: &str) -> Result<(), OperationsError> {
    if raw.trim().is_empty() || raw.len() > MAX_DAG_RUN_TITLE_BYTES || raw.contains('\0') {
        return Err(OperationsError::Bounds("dag_run title"));
    }
    Ok(())
}

pub(super) fn check_timestamp_non_negative(
    ts: i64,
    label: &'static str,
) -> Result<(), OperationsError> {
    if ts < 0 {
        return Err(OperationsError::Bounds(label));
    }
    Ok(())
}

pub(super) fn map_sqlite_conflict(err: crate::pg_db::Error, label: &'static str) -> DagRunError {
    if err.is_constraint_violation() {
        return DagRunError::Operations(OperationsError::Conflict(label));
    }
    DagRunError::Operations(OperationsError::from(err))
}
