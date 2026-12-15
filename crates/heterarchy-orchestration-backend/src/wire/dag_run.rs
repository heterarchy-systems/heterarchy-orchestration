//! Strongly-typed HTTP wire contracts for DAG-run Graph execution, two-phase
//! member watermarks, flat `(dag_run_id, seq)` structured event logs, adversarial
//! verifier panels, and diff-digest quorum convergence/settlement.
//!
//! Every request, query, and response struct enforces `#[serde(rename_all = "camelCase",
//! deny_unknown_fields)]` so caller typos and extraneous or secret-bearing fields
//! fail closed at the transport boundary before reaching runtime or Postgres catalogs.

use std::collections::BTreeMap;
use std::str::FromStr;

use heterarchy_contracts::StaffingPolicyKind;
use heterarchy_orchestration_operations::organization::DagRunTeamRef;
use heterarchy_orchestration_operations::{
    DagRunAcceptanceCriterionState, DagRunClaimedTurnBatch, DagRunCommitOid,
    DagRunConvergenceGateOutcome, DagRunEventRecord, DagRunEventsPage, DagRunMemberIdentity,
    DagRunMemberRecord, DagRunPanelSeatRecord, DagRunRecord, DagRunRoleKind, DagRunSnapshot,
    DagRunVerdictRecord, DagRunVerificationPanelRecord, DagRunWorkspaceMode, ForgeWorktreeRef,
    LatestExecutionSnapshot, PostDagRunEventOutcome,
};
use heterarchy_orchestration_runtime::{DagRunModelSwitchOutcome, DagRunModelSwitchTarget};
use heterarchy_orchestration_sessions::{
    AgentProfileId, AgentProfileRevision, ExecutionPreference,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::wire::autonomy_loop::{
    ExecutionAuthorWire, ExecutionPreferenceWire, PrincipalIdentityWire, encode_sha256_hex,
    parse_sha256_hex,
};
use crate::{ApiError, RuntimeError, canonical_uuid};

mod autonomous;
mod convergence;
mod dispatch;
mod forge_bridge;

pub(crate) use autonomous::resolve_launch_permissions;
pub use autonomous::{
    DagRunDriverControlResponse, LaunchAcceptanceCriterionWire, LaunchAutonomousDagRunRequest,
    LaunchAutonomousDagRunResponse, LaunchDagRunAgentSlotWire, LaunchDagRunMcpServerWire,
    PauseAutonomousDagRunRequest, ResumeAutonomousDagRunRequest,
};
pub use convergence::{
    ConvergenceLoopSpecWire, ConvergenceRoundRecordWire, DagRunConvergenceProjectionResponse,
    EdgeDispatchedPromptReceiptWire, HandoffAcceptanceCriterionWire, StructuredHandoffPacketWire,
};
pub use dispatch::{
    CommittedExecutionSnapshotWire, DispatchDagRunTurnRequest, DispatchDagRunTurnResponse,
    DispatchedTurnDispositionWire, DispatchedTurnSupervisionWire,
};
pub use forge_bridge::{
    ForgeConvergeDagRunRequest, ForgeConvergeDagRunResponse, ForgeSettleDagRunRequest,
    ForgeSettleDagRunResponse, SyncAutonomyOutboxRequest, SyncAutonomyOutboxResponse,
};

pub use heterarchy_orchestration_runtime::dag_run_autonomous::MAX_TERMINAL_SUMMARY_BYTES;

/// Maximum JSON request body size accepted by DAG-run HTTP endpoints (`128 KiB`).
pub const MAX_DAG_RUN_HTTP_BODY_BYTES: usize = 131_072;

/// Uniform transport error envelope returned for DAG-run domain rejections.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunErrorResponse {
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

impl DagRunErrorResponse {
    #[must_use]
    pub fn permanent(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_owned(),
            message: message.into(),
            retryable: false,
        }
    }
}

/// Request to create or idempotently replay a DAG run.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateDagRunRequest {
    pub request_id: String,
    pub title: String,
    pub max_members: u32,
    pub max_spawn_depth: u8,
    pub max_total_turns: u64,
    pub required_verifier_quorum: u32,
    pub baseline_commit_oid: String,
    pub baseline_tree_blake3_hex: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<crate::wire::WorkspaceQueryScope>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staffing_policy: Option<String>,
}

/// Request to create or replay a DAG run using Forge's pinned source baseline.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeCreateDagRunRequest {
    pub request_id: String,
    pub title: String,
    pub max_members: u32,
    pub max_spawn_depth: u8,
    pub max_total_turns: u64,
    pub required_verifier_quorum: u32,
    pub scope: crate::wire::WorkspaceQueryScope,
    pub forge_session_id: String,
    pub baseline_member_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staffing_policy: Option<String>,
}

/// Optional pagination limit when listing DAG runs in a Workspace.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ListDagRunsQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// Canonical wire readback of a durable [`DagRunRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunWire {
    pub dag_run_id: Uuid,
    pub workspace_id: Uuid,
    pub title: String,
    pub state: String,
    pub execution_plan: String,
    pub staffing_policy: String,
    pub max_members: u32,
    pub max_spawn_depth: u8,
    pub max_total_turns: u64,
    pub total_turns_used: u64,
    pub required_verifier_quorum: u32,
    pub baseline_commit_oid: String,
    pub baseline_tree_blake3_hex: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub converged_commit_oid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub converged_tree_blake3_hex: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub converged_diff_digest_hex: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settlement_request_id: Option<Uuid>,
    pub revision: u64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub replayed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub excluded_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<Uuid>,
    /// Present exactly when the bound Team belongs to a native Organization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization_id: Option<Uuid>,
}

impl DagRunWire {
    /// Project the run's Team binding: legacy Workspace Teams carry only
    /// `teamId`; native Organization Teams also carry `organizationId`.
    #[must_use]
    pub const fn with_team(mut self, team: Option<DagRunTeamRef>) -> Self {
        if let Some(team) = team {
            self.team_id = Some(team.team_id);
            self.organization_id = team.organization_id;
        } else {
            self.team_id = None;
            self.organization_id = None;
        }
        self
    }
}

impl From<&DagRunRecord> for DagRunWire {
    fn from(run: &DagRunRecord) -> Self {
        Self {
            dag_run_id: run.dag_run_id(),
            workspace_id: run.workspace_id().into_uuid(),
            title: run.title().to_owned(),
            state: run.state().as_str().to_owned(),
            execution_plan: run.execution_plan().as_str().to_owned(),
            staffing_policy: run.staffing_policy().as_str().to_owned(),
            max_members: run.max_members(),
            max_spawn_depth: run.max_spawn_depth(),
            max_total_turns: run.max_total_turns(),
            total_turns_used: run.total_turns_used(),
            required_verifier_quorum: run.required_verifier_quorum(),
            baseline_commit_oid: run.baseline_commit_oid().as_str().to_owned(),
            baseline_tree_blake3_hex: encode_sha256_hex(run.baseline_tree_blake3()),
            converged_commit_oid: run
                .converged_commit_oid()
                .map(|oid| oid.as_str().to_owned()),
            converged_tree_blake3_hex: run.converged_tree_blake3().map(encode_sha256_hex),
            converged_diff_digest_hex: run.converged_diff_digest().map(encode_sha256_hex),
            settlement_request_id: run.settlement_request_id(),
            revision: run.revision(),
            created_at_ms: run.created_at_ms(),
            updated_at_ms: run.updated_at_ms(),
            replayed: run.replayed(),
            excluded_models: run.excluded_models().iter().cloned().collect(),
            team_id: None,
            organization_id: None,
        }
    }
}

/// Response returned when creating or replaying a DAG run.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateDagRunResponse {
    pub run: DagRunWire,
}

/// Forge-backed creation receipt with the authenticated Orchestration caller identity.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeCreateDagRunResponse {
    pub run: DagRunWire,
    pub principal: PrincipalIdentityWire,
}

/// Bounded list of DAG runs within a Workspace.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunListResponse {
    pub runs: Vec<DagRunWire>,
}

/// Three-axis identity projection of a DAG-run member.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunMemberIdentityWire {
    pub profile_id: Uuid,
    pub participant_id: Uuid,
    pub principal: PrincipalIdentityWire,
}

impl From<DagRunMemberIdentity> for DagRunMemberIdentityWire {
    fn from(identity: DagRunMemberIdentity) -> Self {
        Self {
            profile_id: identity.profile_id().into_uuid(),
            participant_id: identity.participant_id(),
            principal: PrincipalIdentityWire::from_principal(identity.principal()),
        }
    }
}

/// Request to add a `Coordinator`, `Worker`, `Helper`, `Verifier`, or `Monitor` to a DAG run.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddDagRunMemberRequest {
    pub member_id: String,
    pub roster_name: String,
    pub role_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_member_id: Option<String>,
    pub workspace_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    pub identity: ExecutionAuthorWire,
}

/// Canonical wire readback of a [`DagRunMemberRecord`], including two-phase watermarks.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunMemberWire {
    pub member_id: Uuid,
    pub dag_run_id: Uuid,
    pub workspace_id: Uuid,
    pub roster_name: String,
    pub role_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_member_id: Option<Uuid>,
    pub spawn_depth: u8,
    pub workspace_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    pub member_state: String,
    pub identity: DagRunMemberIdentityWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_preference: Option<ExecutionPreferenceWire>,
    pub committed_seen_seq: u64,
    pub inflight_target_seq: u64,
    pub queued_wake_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_snapshot_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_snapshot_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_snapshot_attempt: Option<u32>,
    pub attempt_epoch: u64,
    pub turns_used: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_output_commit_oid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_output_tree_blake3_hex: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

impl DagRunMemberWire {
    /// Attach an authoritative [`ExecutionPreferenceWire`] to this member projection.
    #[must_use]
    pub fn with_execution_preference(
        mut self,
        execution_preference: Option<ExecutionPreferenceWire>,
    ) -> Self {
        self.execution_preference = execution_preference;
        self
    }

    /// Attach a fallback latest committed execution snapshot `(snapshot_id, attempt)`
    /// when `active_snapshot_id` is absent and the member has executed at least one turn.
    #[must_use]
    pub const fn with_latest_snapshot(mut self, latest: Option<LatestExecutionSnapshot>) -> Self {
        if self.active_snapshot_id.is_none()
            && self.attempt_epoch > 0
            && let Some(snapshot) = latest
            && snapshot.attempt >= 1
        {
            self.latest_snapshot_id = Some(snapshot.snapshot_id);
            self.latest_snapshot_attempt = Some(snapshot.attempt);
        }
        self
    }

    /// Project a [`DagRunMemberRecord`] together with its optional authoritative
    /// [`ExecutionPreference`].
    #[must_use]
    pub fn from_record_with_preference(
        member: &DagRunMemberRecord,
        execution_preference: Option<&ExecutionPreference>,
    ) -> Self {
        Self::from_record_with_projections(member, execution_preference, None)
    }

    /// Project a [`DagRunMemberRecord`] together with its optional authoritative
    /// [`ExecutionPreference`] and latest committed execution snapshot reference.
    #[must_use]
    pub fn from_record_with_projections(
        member: &DagRunMemberRecord,
        execution_preference: Option<&ExecutionPreference>,
        latest_snapshot: Option<LatestExecutionSnapshot>,
    ) -> Self {
        Self::from(member)
            .with_execution_preference(
                execution_preference.map(ExecutionPreferenceWire::from_execution_preference),
            )
            .with_latest_snapshot(latest_snapshot)
    }
}

impl From<&DagRunMemberRecord> for DagRunMemberWire {
    fn from(member: &DagRunMemberRecord) -> Self {
        let (latest_snapshot_id, latest_snapshot_attempt) = match member.active_snapshot_id() {
            Some(id) => (
                Some(id),
                u32::try_from(member.attempt_epoch())
                    .ok()
                    .filter(|&attempt| attempt >= 1),
            ),
            None => (None, None),
        };
        Self {
            member_id: member.member_id(),
            dag_run_id: member.dag_run_id(),
            workspace_id: member.workspace_id().into_uuid(),
            roster_name: member.roster_name().to_owned(),
            role_kind: member.role_kind().as_str().to_owned(),
            parent_member_id: member.parent_member_id(),
            spawn_depth: member.spawn_depth(),
            workspace_mode: member.workspace_mode().as_str().to_owned(),
            worktree_path: member.worktree_path().map(|path| path.as_str().to_owned()),
            member_state: member.member_state().as_str().to_owned(),
            identity: DagRunMemberIdentityWire::from(member.identity()),
            execution_preference: None,
            committed_seen_seq: member.committed_seen_seq(),
            inflight_target_seq: member.inflight_target_seq(),
            queued_wake_seq: member.queued_wake_seq(),
            active_snapshot_id: member.active_snapshot_id(),
            latest_snapshot_id,
            latest_snapshot_attempt,
            attempt_epoch: member.attempt_epoch(),
            turns_used: member.turns_used(),
            last_output_commit_oid: member
                .last_output_commit_oid()
                .map(|oid| oid.as_str().to_owned()),
            last_output_tree_blake3_hex: member.last_output_tree_blake3().map(encode_sha256_hex),
            created_at_ms: member.created_at_ms(),
            updated_at_ms: member.updated_at_ms(),
        }
    }
}

/// Explicit empty request body for killing a DAG-run member and cascade-cancelling its helpers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KillDagRunMemberRequest {}

/// Response listing the killed target member and any cascade-cancelled descendant helpers.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct KillDagRunMemberResponse {
    pub killed_members: Vec<DagRunMemberWire>,
}

/// Request to append a structured event to `ops_dag_run_events(dag_run_id, seq)` and wake mentioned members.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PostDagRunEventRequest {
    pub event_id: String,
    /// Optional author member ID; `None` posts as `SYSTEM`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_member_id: Option<String>,
    pub body: String,
}

/// Query parameters for incremental DAG-run event reads (`GET .../events?afterSeq=...&limit=...`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReadDagRunEventsQuery {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

/// Canonical wire projection of one [`DagRunEventRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunEventWire {
    pub event_id: Uuid,
    pub workspace_id: Uuid,
    pub dag_run_id: Uuid,
    pub seq: u64,
    pub author_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_member_id: Option<Uuid>,
    pub author_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_epoch: Option<u64>,
    pub body: String,
    pub created_at_ms: i64,
}

impl From<&DagRunEventRecord> for DagRunEventWire {
    fn from(event: &DagRunEventRecord) -> Self {
        Self {
            event_id: event.event_id(),
            workspace_id: event.workspace_id().into_uuid(),
            dag_run_id: event.dag_run_id(),
            seq: event.seq(),
            author_kind: event.author_kind().as_str().to_owned(),
            author_member_id: event.author_member_id(),
            author_name: event.author_name().to_owned(),
            author_epoch: event.author_epoch(),
            body: event.body().to_owned(),
            created_at_ms: event.created_at_ms(),
        }
    }
}

/// Response returned after appending a DAG-run structured event.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PostDagRunEventResponse {
    pub event: DagRunEventWire,
    pub woken_member_ids: Vec<Uuid>,
    pub coalesced_wake_member_ids: Vec<Uuid>,
    pub replayed: bool,
}

impl From<&PostDagRunEventOutcome> for PostDagRunEventResponse {
    fn from(outcome: &PostDagRunEventOutcome) -> Self {
        Self {
            event: DagRunEventWire::from(outcome.event()),
            woken_member_ids: outcome.woken_member_ids().to_vec(),
            coalesced_wake_member_ids: outcome.coalesced_wake_member_ids().to_vec(),
            replayed: outcome.replayed(),
        }
    }
}

/// Incremental page of DAG-run structured events ordered by monotonic `seq`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunEventsPageResponse {
    pub events: Vec<DagRunEventWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_after_seq: Option<u64>,
    pub has_more: bool,
}

impl From<&DagRunEventsPage> for DagRunEventsPageResponse {
    fn from(page: &DagRunEventsPage) -> Self {
        Self {
            events: page.events().iter().map(DagRunEventWire::from).collect(),
            next_after_seq: page.next_after_seq(),
            has_more: page.has_more(),
        }
    }
}

/// Coalesced single-flight turn event batch bound to `(committed_seen_seq, inflight_target_seq]`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunClaimedTurnBatchWire {
    pub dag_run_id: Uuid,
    pub member: DagRunMemberWire,
    pub snapshot_id: Uuid,
    pub committed_seen_seq: u64,
    pub inflight_target_seq: u64,
    pub events: Vec<DagRunEventWire>,
    pub total_body_bytes: usize,
}

impl From<&DagRunClaimedTurnBatch> for DagRunClaimedTurnBatchWire {
    fn from(batch: &DagRunClaimedTurnBatch) -> Self {
        Self {
            dag_run_id: batch.dag_run_id(),
            member: DagRunMemberWire::from(batch.member()),
            snapshot_id: batch.snapshot_id(),
            committed_seen_seq: batch.committed_seen_seq(),
            inflight_target_seq: batch.inflight_target_seq(),
            events: batch.events().iter().map(DagRunEventWire::from).collect(),
            total_body_bytes: batch.total_body_bytes(),
        }
    }
}

/// Request to switch a `SuspendedQuota` member's model or profile at an attempt boundary
/// without losing unread DAG-run events.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwitchDagRunMemberModelRequest {
    /// Rebind to an existing active `AgentProfileId` when supplied without `new_preference`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_profile_id: Option<String>,
    /// Mutate `profile_id` at `expected_profile_revision` with `new_preference`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_profile_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_preference: Option<ExecutionPreferenceWire>,
}

impl SwitchDagRunMemberModelRequest {
    pub(crate) fn to_target(&self) -> Result<DagRunModelSwitchTarget, ApiError> {
        if let Some(new_profile_raw) = &self.new_profile_id {
            if self.request_id.is_some()
                || self.profile_id.is_some()
                || self.expected_profile_revision.is_some()
                || self.new_preference.is_some()
            {
                return Err(ApiError::Runtime(RuntimeError::InvalidInput));
            }
            let new_profile_id = AgentProfileId::from_uuid(canonical_uuid(new_profile_raw)?)
                .map_err(|_| ApiError::InvalidIdentity)?;
            return Ok(DagRunModelSwitchTarget::RebindActiveProfile { new_profile_id });
        }

        let request_id = canonical_uuid(
            self.request_id
                .as_deref()
                .ok_or(ApiError::Runtime(RuntimeError::InvalidInput))?,
        )?;
        let profile_uuid = canonical_uuid(
            self.profile_id
                .as_deref()
                .ok_or(ApiError::Runtime(RuntimeError::InvalidInput))?,
        )?;
        let profile_id =
            AgentProfileId::from_uuid(profile_uuid).map_err(|_| ApiError::InvalidIdentity)?;
        let expected_rev_raw = self
            .expected_profile_revision
            .ok_or(ApiError::Runtime(RuntimeError::InvalidInput))?;
        let expected_profile_revision = AgentProfileRevision::new(expected_rev_raw)
            .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
        let new_preference = self
            .new_preference
            .as_ref()
            .ok_or(ApiError::Runtime(RuntimeError::InvalidInput))?
            .to_execution_preference()
            .map_err(RuntimeError::from)
            .map_err(ApiError::Runtime)?;
        Ok(DagRunModelSwitchTarget::UpdateProfilePreference {
            request_id,
            profile_id,
            expected_profile_revision,
            new_preference,
        })
    }
}

/// Receipt returned after switching a `SuspendedQuota` member's model and requeuing it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunModelSwitchResponse {
    pub member: DagRunMemberWire,
    pub profile_id: Uuid,
    pub profile_revision: i64,
    pub resolved_preference: ExecutionPreferenceWire,
}

impl DagRunModelSwitchResponse {
    /// Attach the fallback latest committed snapshot onto `self.member`.
    #[must_use]
    pub fn with_member_latest_snapshot(mut self, latest: Option<LatestExecutionSnapshot>) -> Self {
        self.member = self.member.with_latest_snapshot(latest);
        self
    }
}

impl From<&DagRunModelSwitchOutcome> for DagRunModelSwitchResponse {
    fn from(outcome: &DagRunModelSwitchOutcome) -> Self {
        let resolved_preference =
            ExecutionPreferenceWire::from_execution_preference(&outcome.resolved_preference);
        Self {
            member: DagRunMemberWire::from(&outcome.member)
                .with_execution_preference(Some(resolved_preference.clone())),
            profile_id: outcome.profile_id.into_uuid(),
            profile_revision: outcome.profile_revision.get(),
            resolved_preference,
        }
    }
}

/// Request to create an explicit lineage-separated DAG-run verification panel.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateDagRunVerificationPanelRequest {
    pub request_id: String,
    pub author_member_ids: Vec<String>,
    pub verifier_member_ids: Vec<String>,
    pub required_quorum: u32,
}

/// Seat projection inside a [`DagRunVerificationPanelWire`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunPanelSeatWire {
    pub member_id: Uuid,
    pub seat_kind: String,
    pub assigned_at_ms: i64,
}

impl From<&DagRunPanelSeatRecord> for DagRunPanelSeatWire {
    fn from(seat: &DagRunPanelSeatRecord) -> Self {
        Self {
            member_id: seat.member_id(),
            seat_kind: seat.seat_kind().as_str().to_owned(),
            assigned_at_ms: seat.assigned_at_ms(),
        }
    }
}

/// Wire projection of a [`DagRunVerificationPanelRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunVerificationPanelWire {
    pub panel_id: Uuid,
    pub dag_run_id: Uuid,
    pub workspace_id: Uuid,
    pub required_quorum: u32,
    pub auto_created: bool,
    pub seats: Vec<DagRunPanelSeatWire>,
    pub created_at_ms: i64,
    pub replayed: bool,
}

impl From<&DagRunVerificationPanelRecord> for DagRunVerificationPanelWire {
    fn from(panel: &DagRunVerificationPanelRecord) -> Self {
        Self {
            panel_id: panel.panel_id(),
            dag_run_id: panel.dag_run_id(),
            workspace_id: panel.workspace_id().into_uuid(),
            required_quorum: panel.required_quorum(),
            auto_created: panel.auto_created(),
            seats: panel
                .seats()
                .iter()
                .map(DagRunPanelSeatWire::from)
                .collect(),
            created_at_ms: panel.created_at_ms(),
            replayed: panel.replayed(),
        }
    }
}

/// Request to record an immutable diff-digest-bound verdict from a lineage-separated `Verifier`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RecordDagRunVerdictRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub panel_id: Option<String>,
    pub verifier_member_id: String,
    pub outcome: String,
    pub reviewed_diff_digest_hex: String,
    pub rationale: String,
}

/// Wire projection of an immutable [`DagRunVerdictRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunVerdictWire {
    pub verdict_id: Uuid,
    pub request_id: Uuid,
    pub panel_id: Uuid,
    pub dag_run_id: Uuid,
    pub verifier_member_id: Uuid,
    pub outcome: String,
    pub reviewed_diff_digest_hex: String,
    pub rationale: String,
    pub recorded_at_ms: i64,
    pub replayed: bool,
}

impl From<&DagRunVerdictRecord> for DagRunVerdictWire {
    fn from(verdict: &DagRunVerdictRecord) -> Self {
        Self {
            verdict_id: verdict.verdict_id(),
            request_id: verdict.request_id(),
            panel_id: verdict.panel_id(),
            dag_run_id: verdict.dag_run_id(),
            verifier_member_id: verdict.verifier_member_id(),
            outcome: verdict.outcome().as_str().to_owned(),
            reviewed_diff_digest_hex: encode_sha256_hex(verdict.reviewed_diff_digest()),
            rationale: verdict.rationale().to_owned(),
            recorded_at_ms: verdict.recorded_at_ms(),
            replayed: verdict.replayed(),
        }
    }
}

/// Consistent full inspection response for `GET /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunInspectionResponse {
    pub run: DagRunWire,
    pub members: Vec<DagRunMemberWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_panel: Option<DagRunVerificationPanelWire>,
    pub verdicts: Vec<DagRunVerdictWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_disposition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_summary: Option<String>,
    /// Run-level acceptance criteria with their latest combined status; always serialized
    /// (`[]` when the run declared none).
    #[serde(default)]
    pub acceptance_criteria: Vec<DagRunAcceptanceCriterionWire>,
}

/// One run-level acceptance criterion with its latest combined Verifier status.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunAcceptanceCriterionWire {
    pub id: String,
    pub text: String,
    /// `PENDING` | `MET` | `UNMET` | `UNOBSERVED`.
    pub status: String,
    /// Bounded evidence of the latest pass; always serialized, `null` when absent.
    pub evidence: Option<String>,
}

impl From<&DagRunAcceptanceCriterionState> for DagRunAcceptanceCriterionWire {
    fn from(state: &DagRunAcceptanceCriterionState) -> Self {
        let latest = state.latest();
        Self {
            id: state.criterion().criterion_id().to_owned(),
            text: state.criterion().text().to_owned(),
            status: latest
                .map_or("PENDING", |verdict| verdict.status().as_str())
                .to_owned(),
            evidence: latest
                .and_then(|verdict| verdict.evidence())
                .map(str::to_owned),
        }
    }
}

impl DagRunInspectionResponse {
    /// Attach the run's acceptance ledger projection.
    #[must_use]
    pub fn with_acceptance_criteria(mut self, ledger: &[DagRunAcceptanceCriterionState]) -> Self {
        self.acceptance_criteria = ledger
            .iter()
            .map(DagRunAcceptanceCriterionWire::from)
            .collect();
        self
    }

    /// Attach live autonomous driver status, optional terminal synthesis disposition, and optional
    /// authoritative terminal summary.
    #[must_use]
    pub fn with_driver_state(
        mut self,
        driver_status: Option<String>,
        terminal_disposition: Option<String>,
        terminal_summary: Option<String>,
    ) -> Self {
        self.driver_status = driver_status;
        self.terminal_disposition = terminal_disposition;
        self.terminal_summary = terminal_summary;
        self
    }

    #[must_use]
    pub fn from_parts(
        snapshot: &DagRunSnapshot,
        panel: Option<&DagRunVerificationPanelRecord>,
        verdicts: &[DagRunVerdictRecord],
    ) -> Self {
        Self::from_parts_with_preferences(snapshot, panel, verdicts, &BTreeMap::new())
    }

    #[must_use]
    pub fn from_parts_with_preferences(
        snapshot: &DagRunSnapshot,
        panel: Option<&DagRunVerificationPanelRecord>,
        verdicts: &[DagRunVerdictRecord],
        preferences: &BTreeMap<AgentProfileId, ExecutionPreference>,
    ) -> Self {
        Self::from_parts_with_preferences_and_snapshots(
            snapshot,
            panel,
            verdicts,
            preferences,
            &BTreeMap::new(),
        )
    }

    #[must_use]
    pub fn from_parts_with_preferences_and_snapshots(
        snapshot: &DagRunSnapshot,
        panel: Option<&DagRunVerificationPanelRecord>,
        verdicts: &[DagRunVerdictRecord],
        preferences: &BTreeMap<AgentProfileId, ExecutionPreference>,
        latest_snapshots: &BTreeMap<Uuid, LatestExecutionSnapshot>,
    ) -> Self {
        Self {
            run: DagRunWire::from(snapshot.run()),
            members: snapshot
                .members()
                .iter()
                .map(|member| {
                    DagRunMemberWire::from_record_with_projections(
                        member,
                        preferences.get(&member.identity().profile_id()),
                        latest_snapshots.get(&member.member_id()).copied(),
                    )
                })
                .collect(),
            verification_panel: panel.map(DagRunVerificationPanelWire::from),
            verdicts: verdicts.iter().map(DagRunVerdictWire::from).collect(),
            driver_status: None,
            terminal_disposition: None,
            terminal_summary: None,
            acceptance_criteria: Vec::new(),
        }
    }
}

/// Explicit convergence target requested by a caller on `POST .../converge`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagRunConvergenceTarget {
    CandidateReady,
    Settled,
}

/// Request to record converged candidate digests, verify the adversarial verifier quorum gate,
/// and transition `Active/Converging -> CandidateReady/Settled`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConvergeDagRunRequest {
    pub request_id: String,
    pub converged_commit_oid: String,
    pub converged_tree_blake3_hex: String,
    pub converged_diff_digest_hex: String,
    /// Optional explicit target (`"CANDIDATE_READY"` or `"SETTLED"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_state: Option<String>,
    /// When `true`, stages the candidate digest (`CANDIDATE_READY`) before verifier verdicts.
    #[serde(default)]
    pub stage_candidate_only: bool,
}

/// Explicit request to settle an already-staged `CandidateReady` DAG run.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettleDagRunRequest {
    pub request_id: String,
}

/// Explicit empty request body for aborting an active or candidate DAG run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AbortDagRunRequest {}

/// Verified quorum proof attached to a converged or settled DAG-run response.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunConvergenceGateWire {
    pub panel_id: Uuid,
    pub dag_run_id: Uuid,
    pub converged_diff_digest_hex: String,
    pub required_quorum: u32,
    pub accepted_verdicts: Vec<DagRunVerdictWire>,
}

impl From<&DagRunConvergenceGateOutcome> for DagRunConvergenceGateWire {
    fn from(gate: &DagRunConvergenceGateOutcome) -> Self {
        Self {
            panel_id: gate.panel_id(),
            dag_run_id: gate.dag_run_id(),
            converged_diff_digest_hex: encode_sha256_hex(gate.converged_diff_digest()),
            required_quorum: gate.required_quorum(),
            accepted_verdicts: gate
                .accepted_verdicts()
                .iter()
                .map(DagRunVerdictWire::from)
                .collect(),
        }
    }
}

/// Response returned from `POST .../converge` or `POST .../settle`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConvergeDagRunResponse {
    pub run: DagRunWire,
    pub settled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<DagRunConvergenceGateWire>,
}

pub(crate) fn parse_optional_staffing_policy(
    raw: Option<&str>,
) -> Result<StaffingPolicyKind, ApiError> {
    match raw {
        None => Ok(StaffingPolicyKind::Auto),
        Some(value) => StaffingPolicyKind::from_str(value)
            .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

pub(crate) fn parse_dag_run_role_kind(raw: &str) -> Result<DagRunRoleKind, ApiError> {
    match raw {
        "coordinator" | "COORDINATOR" => Ok(DagRunRoleKind::Coordinator),
        "worker" | "WORKER" => Ok(DagRunRoleKind::Worker),
        "helper" | "HELPER" => Ok(DagRunRoleKind::Helper),
        "verifier" | "VERIFIER" => Ok(DagRunRoleKind::Verifier),
        "monitor" | "MONITOR" => Ok(DagRunRoleKind::Monitor),
        "researcher" | "RESEARCHER" => Ok(DagRunRoleKind::Researcher),
        "reviewer" | "REVIEWER" => Ok(DagRunRoleKind::Reviewer),
        "synthesizer" | "SYNTHESIZER" => Ok(DagRunRoleKind::Synthesizer),
        _ => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

pub(crate) fn parse_dag_run_workspace_mode(raw: &str) -> Result<DagRunWorkspaceMode, ApiError> {
    match raw {
        "inherit" | "INHERIT" => Ok(DagRunWorkspaceMode::Inherit),
        "share" | "SHARE" => Ok(DagRunWorkspaceMode::Share),
        "branch" | "BRANCH" => Ok(DagRunWorkspaceMode::Branch),
        _ => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

pub(crate) fn parse_dag_run_convergence_target(
    raw: &str,
) -> Result<DagRunConvergenceTarget, ApiError> {
    match raw {
        "candidate_ready" | "candidateReady" | "CANDIDATE_READY" => {
            Ok(DagRunConvergenceTarget::CandidateReady)
        }
        "settled" | "SETTLED" => Ok(DagRunConvergenceTarget::Settled),
        _ => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

pub(crate) fn parse_dag_run_commit_oid(raw: &str) -> Result<DagRunCommitOid, ApiError> {
    DagRunCommitOid::new(raw).map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))
}

pub(crate) fn parse_non_zero_digest_hex(raw: &str) -> Result<[u8; 32], ApiError> {
    let digest = parse_sha256_hex(raw)?;
    if digest == [0_u8; 32] {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    Ok(digest)
}

pub(crate) fn parse_optional_worktree(
    raw: Option<&str>,
) -> Result<Result<Option<ForgeWorktreeRef>, DagRunErrorResponse>, ApiError> {
    let Some(path_str) = raw else {
        return Ok(Ok(None));
    };
    match ForgeWorktreeRef::new(std::path::PathBuf::from(path_str)) {
        Ok(valid) => Ok(Ok(Some(valid))),
        Err(
            heterarchy_orchestration_operations::SnapshotValidationError::ForbiddenSsdBuildWorktree,
        ) => Ok(Err(DagRunErrorResponse::permanent(
            "FORBIDDEN_SSD_BUILD_WORKTREE",
            "DAG-run worktrees under /Volumes/256.SSD/RustBuild are strictly forbidden",
        ))),
        Err(_) => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dag_run_wire_requests_reject_unknown_fields() {
        let unknown_in_run = r#"{
            "requestId": "0196ed00-0000-7000-8000-000000000001",
            "title": "DAG Run",
            "maxMembers": 8,
            "maxSpawnDepth": 2,
            "maxTotalTurns": 64,
            "requiredVerifierQuorum": 1,
            "baselineCommitOid": "0123456789abcdef0123456789abcdef01234567",
            "baselineTreeBlake3Hex": "1111111111111111111111111111111111111111111111111111111111111111",
            "unexpectedSecret": "leaked"
        }"#;
        assert!(serde_json::from_str::<CreateDagRunRequest>(unknown_in_run).is_err());

        let unknown_in_verdict = r#"{
            "requestId": "0196ed00-0000-7000-8000-000000000002",
            "verifierMemberId": "0196ed00-0000-7000-8000-000000000003",
            "outcome": "ACCEPTED",
            "reviewedDiffDigestHex": "2222222222222222222222222222222222222222222222222222222222222222",
            "rationale": "verified",
            "extraField": true
        }"#;
        assert!(serde_json::from_str::<RecordDagRunVerdictRequest>(unknown_in_verdict).is_err());

        let unknown_in_forge_converge = r#"{
            "requestId": "0196ed00-0000-7000-8000-000000000004",
            "sessionId": "0196ed00-0000-7000-8000-000000000005",
            "unexpected": 1
        }"#;
        assert!(
            serde_json::from_str::<ForgeConvergeDagRunRequest>(unknown_in_forge_converge).is_err()
        );

        let unknown_in_forge_settle = r#"{
            "requestId": "0196ed00-0000-7000-8000-000000000006",
            "sessionId": "0196ed00-0000-7000-8000-000000000007",
            "coordinatorAgentId": "0196ed00-0000-7000-8000-000000000008",
            "unexpected": 1
        }"#;
        assert!(serde_json::from_str::<ForgeSettleDagRunRequest>(unknown_in_forge_settle).is_err());

        let unknown_in_outbox_sync = r#"{
            "migrationId": "0196ed00-0000-7000-8000-000000000009",
            "unexpected": 1
        }"#;
        assert!(serde_json::from_str::<SyncAutonomyOutboxRequest>(unknown_in_outbox_sync).is_err());
    }

    #[test]
    fn forge_create_dag_run_wire_requires_scope_session_and_member_without_client_digests() {
        let valid = r#"{
            "requestId": "0196ed00-0000-7000-8000-000000000020",
            "title": "Native DAG Run",
            "maxMembers": 8,
            "maxSpawnDepth": 2,
            "maxTotalTurns": 64,
            "requiredVerifierQuorum": 1,
            "scope": {
                "workspaceId": "0196ed00-0000-7000-8000-000000000021",
                "locationId": "0196ed00-0000-7000-8000-000000000022",
                "locationRevision": 1,
                "workspaceRevision": 1,
                "locator": "forge://workspace"
            },
            "forgeSessionId": "0196ed00-0000-7000-8000-000000000023",
            "baselineMemberId": "0196ed00-0000-7000-8000-000000000024"
        }"#;
        assert!(serde_json::from_str::<ForgeCreateDagRunRequest>(valid).is_ok());

        let client_digest = valid.replace(
            "\"baselineMemberId\"",
            "\"baselineCommitOid\": \"0123456789abcdef0123456789abcdef01234567\", \"baselineMemberId\"",
        );
        assert!(serde_json::from_str::<ForgeCreateDagRunRequest>(&client_digest).is_err());

        let missing_session = valid.replace(
            "\"forgeSessionId\": \"0196ed00-0000-7000-8000-000000000023\",",
            "",
        );
        assert!(serde_json::from_str::<ForgeCreateDagRunRequest>(&missing_session).is_err());
    }

    #[test]
    fn dispatch_dag_run_turn_request_roundtrips_domain_and_rejects_ssd_worktree()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::wire::autonomy_loop::{ExecutionPermissionsWire, ExecutionTimeoutsWire};
        use forge_domain::WorkspaceId;

        let ws = WorkspaceId::from_uuid(Uuid::from_u128(0x501));
        let run_id = Uuid::from_u128(0x502);
        let member_id = Uuid::from_u128(0x503);
        let wire = DispatchDagRunTurnRequest {
            snapshot_request_id: Uuid::from_u128(0x504).to_string(),
            snapshot_id: Uuid::from_u128(0x505).to_string(),
            activity_id: Uuid::from_u128(0x506).to_string(),
            default_worktree_path: "/var/tmp/forge-dag-run/dispatch-worker".to_owned(),
            lease_id: Uuid::from_u128(0x507).to_string(),
            lease_revision: 2,
            lease_expires_at_ms: 90_000,
            mcp_grant: None,
            permissions: ExecutionPermissionsWire {
                allow_workspace_write: true,
                allow_local_shell: true,
                allow_network: false,
            },
            timeouts: ExecutionTimeoutsWire {
                startup_timeout_ms: 2_000,
                execution_timeout_ms: 10_000,
                termination_grace_ms: 1_000,
            },
            dispatched_at_ms: Some(12_345),
            clean_exit_output_commit_oid: Some("a".repeat(40)),
            clean_exit_output_tree_blake3_hex: Some("b2".repeat(32)),
            forge_session_id: None,
            allow_subagents: false,
        };
        let domain = wire
            .to_domain(ws, run_id, member_id, 9_999)
            .map_err(|e| format!("unexpected api error: {e:?}"))?
            .map_err(|rej| format!("unexpected domain rejection: {rej:?}"))?;
        assert!(!domain.allow_subagents);
        assert_eq!(DispatchDagRunTurnRequest::from(&domain), wire);

        let mut ssd_wire = wire;
        ssd_wire.default_worktree_path = "/Volumes/256.SSD/RustBuild/bad-worktree".to_owned();
        let Err(rejected) = ssd_wire
            .to_domain(ws, run_id, member_id, 9_999)
            .map_err(|e| format!("unexpected api error: {e:?}"))?
        else {
            return Err("expected SSD worktree rejection".into());
        };
        assert_eq!(rejected.code, "FORBIDDEN_SSD_BUILD_WORKTREE");
        Ok(())
    }
}
