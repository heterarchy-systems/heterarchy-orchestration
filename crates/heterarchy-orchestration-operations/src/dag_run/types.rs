//! Domain records, enums, commands, and queries for DAG runs, member rosters,
//! two-phase watermarks, and flat `(dag_run_id, seq)` structured event logs.

use std::collections::BTreeSet;

use forge_domain::{DagNodeId, DagRevisionNumber, GoalId, WorkspaceId};
use heterarchy_contracts::{ExecutionPlanKind, StaffingPolicyKind};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use super::{
    DagRunCommitOid, DagRunMemberIdentity, MAX_DAG_RUN_MEMBERS, MAX_DAG_RUN_SPAWN_DEPTH,
    MAX_DAG_RUN_TOTAL_TURNS, MAX_DAG_RUN_VERIFIER_QUORUM, check_timestamp_non_negative,
    execution_snapshot_scope_for_dag_run, validate_non_nil_uuid, validate_non_zero_digest,
    validate_roster_name, validate_title, validate_workspace_id,
};
use crate::{ForgeWorktreeRef, OperationsError, validate_chat_text};

pub(super) const DAG_RUN_ID_DOMAIN: &[u8] = b"heterarchy.orchestration.dag_run.run_id.v1\0";
pub(super) const DAG_RUN_DIGEST_DOMAIN: &[u8] = b"heterarchy.orchestration.dag_run.run_create.v1\0";

/// Durable lifecycle state of a DAG run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DagRunState {
    Active,
    Converging,
    CandidateReady,
    Settled,
    Aborted,
}

impl DagRunState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Converging => "CONVERGING",
            Self::CandidateReady => "CANDIDATE_READY",
            Self::Settled => "SETTLED",
            Self::Aborted => "ABORTED",
        }
    }

    /// Parse a canonical uppercase state label.
    ///
    /// # Errors
    /// Rejects unknown state strings.
    pub fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "ACTIVE" => Ok(Self::Active),
            "CONVERGING" => Ok(Self::Converging),
            "CANDIDATE_READY" => Ok(Self::CandidateReady),
            "SETTLED" => Ok(Self::Settled),
            "ABORTED" => Ok(Self::Aborted),
            _ => Err(OperationsError::Corrupt("dag_run state")),
        }
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Settled | Self::Aborted)
    }
}

/// Authority role of a member in a DAG-run roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DagRunRoleKind {
    Coordinator,
    Worker,
    Helper,
    Verifier,
    Monitor,
    Researcher,
    Reviewer,
    Synthesizer,
}

impl DagRunRoleKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Coordinator => "COORDINATOR",
            Self::Worker => "WORKER",
            Self::Helper => "HELPER",
            Self::Verifier => "VERIFIER",
            Self::Monitor => "MONITOR",
            Self::Researcher => "RESEARCHER",
            Self::Reviewer => "REVIEWER",
            Self::Synthesizer => "SYNTHESIZER",
        }
    }

    /// Parse a canonical uppercase role label.
    ///
    /// # Errors
    /// Rejects unknown role strings.
    pub fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "COORDINATOR" => Ok(Self::Coordinator),
            "WORKER" => Ok(Self::Worker),
            "HELPER" => Ok(Self::Helper),
            "VERIFIER" => Ok(Self::Verifier),
            "MONITOR" => Ok(Self::Monitor),
            "RESEARCHER" => Ok(Self::Researcher),
            "REVIEWER" => Ok(Self::Reviewer),
            "SYNTHESIZER" => Ok(Self::Synthesizer),
            _ => Err(OperationsError::Corrupt("dag_run role_kind")),
        }
    }

    /// Returns `true` when this role is permitted to hold scoped workspace-write authority.
    #[must_use]
    pub const fn may_write_workspace(self) -> bool {
        matches!(self, Self::Worker | Self::Helper)
    }

    /// Returns `true` when this role must operate strictly read-only with respect to repository files.
    #[must_use]
    pub const fn is_read_only_workspace_role(self) -> bool {
        !self.may_write_workspace()
    }
}

/// Worktree isolation mode assigned to a DAG-run member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DagRunWorkspaceMode {
    Inherit,
    Share,
    Branch,
}

impl DagRunWorkspaceMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Inherit => "INHERIT",
            Self::Share => "SHARE",
            Self::Branch => "BRANCH",
        }
    }

    /// Parse a canonical uppercase workspace-mode label.
    ///
    /// # Errors
    /// Rejects unknown workspace-mode strings.
    pub fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "INHERIT" => Ok(Self::Inherit),
            "SHARE" => Ok(Self::Share),
            "BRANCH" => Ok(Self::Branch),
            _ => Err(OperationsError::Corrupt("dag_run workspace_mode")),
        }
    }
}

/// Durable execution/wakeup state of a DAG-run member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DagRunMemberState {
    Waiting,
    WakeQueued,
    Working,
    SuspendedQuota,
    Stopped,
    Killed,
}

impl DagRunMemberState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Waiting => "WAITING",
            Self::WakeQueued => "WAKE_QUEUED",
            Self::Working => "WORKING",
            Self::SuspendedQuota => "SUSPENDED_QUOTA",
            Self::Stopped => "STOPPED",
            Self::Killed => "KILLED",
        }
    }

    /// Parse a canonical uppercase member state label.
    ///
    /// # Errors
    /// Rejects unknown state strings.
    pub fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "WAITING" => Ok(Self::Waiting),
            "WAKE_QUEUED" => Ok(Self::WakeQueued),
            "WORKING" => Ok(Self::Working),
            "SUSPENDED_QUOTA" => Ok(Self::SuspendedQuota),
            "STOPPED" => Ok(Self::Stopped),
            "KILLED" => Ok(Self::Killed),
            _ => Err(OperationsError::Corrupt("dag_run member_state")),
        }
    }
}

/// Durable DAG-run record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunRecord {
    pub(super) dag_run_id: Uuid,
    pub(super) workspace_id: WorkspaceId,
    pub(super) title: String,
    pub(super) execution_plan: ExecutionPlanKind,
    pub(super) staffing_policy: StaffingPolicyKind,
    pub(super) state: DagRunState,
    pub(super) max_members: u32,
    pub(super) max_spawn_depth: u8,
    pub(super) max_total_turns: u64,
    pub(super) total_turns_used: u64,
    pub(super) required_verifier_quorum: u32,
    pub(super) baseline_commit_oid: DagRunCommitOid,
    pub(super) baseline_tree_blake3: [u8; 32],
    pub(super) converged_commit_oid: Option<DagRunCommitOid>,
    pub(super) converged_tree_blake3: Option<[u8; 32]>,
    pub(super) converged_diff_digest: Option<[u8; 32]>,
    pub(super) settlement_request_id: Option<Uuid>,
    pub(super) revision: u64,
    pub(super) created_at_ms: i64,
    pub(super) updated_at_ms: i64,
    pub(super) replayed: bool,
    pub(in crate::dag_run) excluded_models: BTreeSet<String>,
}

impl DagRunRecord {
    #[must_use]
    pub const fn dag_run_id(&self) -> Uuid {
        self.dag_run_id
    }

    #[must_use]
    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace_id
    }

    #[must_use]
    pub fn title(&self) -> &str {
        &self.title
    }

    #[must_use]
    pub const fn execution_plan(&self) -> ExecutionPlanKind {
        self.execution_plan
    }

    #[must_use]
    pub const fn staffing_policy(&self) -> StaffingPolicyKind {
        self.staffing_policy
    }

    /// Derive the canonical `(goal_id, dag_revision, node_id)` execution-snapshot
    /// scope for all member attempts belonging to this DAG run.
    #[must_use]
    pub const fn execution_snapshot_scope(&self) -> (GoalId, DagRevisionNumber, DagNodeId) {
        execution_snapshot_scope_for_dag_run(self.dag_run_id)
    }

    #[must_use]
    pub const fn state(&self) -> DagRunState {
        self.state
    }

    #[must_use]
    pub const fn max_members(&self) -> u32 {
        self.max_members
    }

    #[must_use]
    pub const fn max_spawn_depth(&self) -> u8 {
        self.max_spawn_depth
    }

    #[must_use]
    pub const fn max_total_turns(&self) -> u64 {
        self.max_total_turns
    }

    #[must_use]
    pub const fn total_turns_used(&self) -> u64 {
        self.total_turns_used
    }

    #[must_use]
    pub const fn required_verifier_quorum(&self) -> u32 {
        self.required_verifier_quorum
    }

    #[must_use]
    pub const fn baseline_commit_oid(&self) -> &DagRunCommitOid {
        &self.baseline_commit_oid
    }

    #[must_use]
    pub const fn baseline_tree_blake3(&self) -> [u8; 32] {
        self.baseline_tree_blake3
    }

    #[must_use]
    pub const fn converged_commit_oid(&self) -> Option<&DagRunCommitOid> {
        self.converged_commit_oid.as_ref()
    }

    #[must_use]
    pub const fn converged_tree_blake3(&self) -> Option<[u8; 32]> {
        self.converged_tree_blake3
    }

    #[must_use]
    pub const fn converged_diff_digest(&self) -> Option<[u8; 32]> {
        self.converged_diff_digest
    }

    #[must_use]
    pub const fn settlement_request_id(&self) -> Option<Uuid> {
        self.settlement_request_id
    }

    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    #[must_use]
    pub const fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }

    #[must_use]
    pub const fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms
    }

    #[must_use]
    pub const fn replayed(&self) -> bool {
        self.replayed
    }

    #[must_use]
    pub const fn excluded_models(&self) -> &BTreeSet<String> {
        &self.excluded_models
    }
}

/// Durable DAG-run member record including two-phase watermarks and output receipts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunMemberRecord {
    pub(super) member_id: Uuid,
    pub(super) dag_run_id: Uuid,
    pub(super) workspace_id: WorkspaceId,
    pub(super) roster_name: String,
    pub(super) role_kind: DagRunRoleKind,
    pub(super) parent_member_id: Option<Uuid>,
    pub(super) spawn_depth: u8,
    pub(super) workspace_mode: DagRunWorkspaceMode,
    pub(super) worktree_path: Option<ForgeWorktreeRef>,
    pub(super) member_state: DagRunMemberState,
    pub(super) identity: DagRunMemberIdentity,
    pub(super) committed_seen_seq: u64,
    pub(super) inflight_target_seq: u64,
    pub(super) queued_wake_seq: u64,
    pub(super) active_snapshot_id: Option<Uuid>,
    pub(super) attempt_epoch: u64,
    pub(super) turns_used: u64,
    pub(super) last_output_commit_oid: Option<DagRunCommitOid>,
    pub(super) last_output_tree_blake3: Option<[u8; 32]>,
    pub(super) created_at_ms: i64,
    pub(super) updated_at_ms: i64,
}

impl DagRunMemberRecord {
    #[must_use]
    pub const fn member_id(&self) -> Uuid {
        self.member_id
    }

    #[must_use]
    pub const fn dag_run_id(&self) -> Uuid {
        self.dag_run_id
    }

    #[must_use]
    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace_id
    }

    #[must_use]
    pub fn roster_name(&self) -> &str {
        &self.roster_name
    }

    #[must_use]
    pub const fn role_kind(&self) -> DagRunRoleKind {
        self.role_kind
    }

    #[must_use]
    pub const fn parent_member_id(&self) -> Option<Uuid> {
        self.parent_member_id
    }

    #[must_use]
    pub const fn spawn_depth(&self) -> u8 {
        self.spawn_depth
    }

    #[must_use]
    pub const fn workspace_mode(&self) -> DagRunWorkspaceMode {
        self.workspace_mode
    }

    #[must_use]
    pub const fn worktree_path(&self) -> Option<&ForgeWorktreeRef> {
        self.worktree_path.as_ref()
    }

    #[must_use]
    pub const fn member_state(&self) -> DagRunMemberState {
        self.member_state
    }

    #[must_use]
    pub const fn identity(&self) -> DagRunMemberIdentity {
        self.identity
    }

    #[must_use]
    pub const fn committed_seen_seq(&self) -> u64 {
        self.committed_seen_seq
    }

    #[must_use]
    pub const fn inflight_target_seq(&self) -> u64 {
        self.inflight_target_seq
    }

    #[must_use]
    pub const fn queued_wake_seq(&self) -> u64 {
        self.queued_wake_seq
    }

    #[must_use]
    pub const fn active_snapshot_id(&self) -> Option<Uuid> {
        self.active_snapshot_id
    }

    #[must_use]
    pub const fn attempt_epoch(&self) -> u64 {
        self.attempt_epoch
    }

    #[must_use]
    pub const fn turns_used(&self) -> u64 {
        self.turns_used
    }

    #[must_use]
    pub const fn last_output_commit_oid(&self) -> Option<&DagRunCommitOid> {
        self.last_output_commit_oid.as_ref()
    }

    #[must_use]
    pub const fn last_output_tree_blake3(&self) -> Option<[u8; 32]> {
        self.last_output_tree_blake3
    }

    #[must_use]
    pub const fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }

    #[must_use]
    pub const fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms
    }
}

/// Consistent read-snapshot of a DAG run and its member roster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunSnapshot {
    pub(super) run: DagRunRecord,
    pub(super) members: Vec<DagRunMemberRecord>,
}

impl DagRunSnapshot {
    #[must_use]
    pub const fn run(&self) -> &DagRunRecord {
        &self.run
    }

    #[must_use]
    pub fn members(&self) -> &[DagRunMemberRecord] {
        &self.members
    }
}

/// Classification of an event author inside `ops_dag_run_events`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DagRunEventAuthorKind {
    Member,
    System,
}

impl DagRunEventAuthorKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Member => "MEMBER",
            Self::System => "SYSTEM",
        }
    }

    /// Parse a canonical uppercase event author kind label.
    ///
    /// # Errors
    /// Rejects unknown author kind strings.
    pub fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "MEMBER" => Ok(Self::Member),
            "SYSTEM" => Ok(Self::System),
            _ => Err(OperationsError::Corrupt("dag_run event author_kind")),
        }
    }
}

/// Author of a DAG-run structured event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagRunEventAuthor {
    Member(Uuid),
    System,
}

/// One structured event row from `ops_dag_run_events(dag_run_id, seq)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunEventRecord {
    pub(super) event_id: Uuid,
    pub(super) workspace_id: WorkspaceId,
    pub(super) dag_run_id: Uuid,
    pub(super) seq: u64,
    pub(super) author_kind: DagRunEventAuthorKind,
    pub(super) author_member_id: Option<Uuid>,
    pub(super) author_name: String,
    pub(super) author_epoch: Option<u64>,
    pub(super) body: String,
    pub(super) created_at_ms: i64,
}

impl DagRunEventRecord {
    #[must_use]
    pub const fn event_id(&self) -> Uuid {
        self.event_id
    }

    #[must_use]
    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace_id
    }

    #[must_use]
    pub const fn dag_run_id(&self) -> Uuid {
        self.dag_run_id
    }

    #[must_use]
    pub const fn seq(&self) -> u64 {
        self.seq
    }

    #[must_use]
    pub const fn author_kind(&self) -> DagRunEventAuthorKind {
        self.author_kind
    }

    #[must_use]
    pub const fn author_member_id(&self) -> Option<Uuid> {
        self.author_member_id
    }

    #[must_use]
    pub fn author_name(&self) -> &str {
        &self.author_name
    }

    #[must_use]
    pub const fn author_epoch(&self) -> Option<u64> {
        self.author_epoch
    }

    #[must_use]
    pub fn body(&self) -> &str {
        &self.body
    }

    #[must_use]
    pub const fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }
}

/// Outcome of posting a DAG-run structured event and updating target member wakeup watermarks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostDagRunEventOutcome {
    pub(super) event: DagRunEventRecord,
    pub(super) woken_member_ids: Vec<Uuid>,
    pub(super) coalesced_wake_member_ids: Vec<Uuid>,
    pub(super) replayed: bool,
}

impl PostDagRunEventOutcome {
    #[must_use]
    pub const fn event(&self) -> &DagRunEventRecord {
        &self.event
    }

    #[must_use]
    pub fn woken_member_ids(&self) -> &[Uuid] {
        &self.woken_member_ids
    }

    #[must_use]
    pub fn coalesced_wake_member_ids(&self) -> &[Uuid] {
        &self.coalesced_wake_member_ids
    }

    #[must_use]
    pub const fn replayed(&self) -> bool {
        self.replayed
    }
}

/// Bounded incremental page of DAG-run structured events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunEventsPage {
    pub(super) events: Vec<DagRunEventRecord>,
    pub(super) next_after_seq: Option<u64>,
    pub(super) has_more: bool,
}

impl DagRunEventsPage {
    #[must_use]
    pub fn events(&self) -> &[DagRunEventRecord] {
        &self.events
    }

    #[must_use]
    pub const fn next_after_seq(&self) -> Option<u64> {
        self.next_after_seq
    }

    #[must_use]
    pub const fn has_more(&self) -> bool {
        self.has_more
    }
}

/// Coalesced event batch claimed under an in-flight snapshot fence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunClaimedTurnBatch {
    pub(super) dag_run_id: Uuid,
    pub(super) member: DagRunMemberRecord,
    pub(super) snapshot_id: Uuid,
    pub(super) committed_seen_seq: u64,
    pub(super) inflight_target_seq: u64,
    pub(super) events: Vec<DagRunEventRecord>,
    pub(super) total_body_bytes: usize,
}

impl DagRunClaimedTurnBatch {
    #[must_use]
    pub const fn dag_run_id(&self) -> Uuid {
        self.dag_run_id
    }

    #[must_use]
    pub const fn member(&self) -> &DagRunMemberRecord {
        &self.member
    }

    #[must_use]
    pub const fn snapshot_id(&self) -> Uuid {
        self.snapshot_id
    }

    #[must_use]
    pub const fn committed_seen_seq(&self) -> u64 {
        self.committed_seen_seq
    }

    #[must_use]
    pub const fn inflight_target_seq(&self) -> u64 {
        self.inflight_target_seq
    }

    #[must_use]
    pub fn events(&self) -> &[DagRunEventRecord] {
        &self.events
    }

    #[must_use]
    pub const fn total_body_bytes(&self) -> usize {
        self.total_body_bytes
    }
}

/// Output commit/tree receipt captured on clean completion of a `Share` or `Branch` member turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunTurnOutput {
    pub commit_oid: DagRunCommitOid,
    pub tree_blake3: [u8; 32],
}

/// Non-clean turn disposition preserving `committed_seen_seq` without losing unread events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagRunTurnFailureDisposition {
    TransientRetry,
    QuotaExceeded,
    Stopped,
}

/// Command to create or idempotently replay a DAG run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateDagRunCommand {
    pub request_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub title: String,
    pub execution_plan: ExecutionPlanKind,
    pub staffing_policy: StaffingPolicyKind,
    pub max_members: u32,
    pub max_spawn_depth: u8,
    pub max_total_turns: u64,
    pub required_verifier_quorum: u32,
    pub excluded_models: BTreeSet<String>,
    pub baseline_commit_oid: DagRunCommitOid,
    pub baseline_tree_blake3: [u8; 32],
    pub created_at_ms: i64,
}

impl CreateDagRunCommand {
    pub(super) fn validate(&self) -> Result<(), OperationsError> {
        validate_dag_run_identity(self.request_id, self.workspace_id, &self.title)?;
        validate_dag_run_limits(
            self.max_members,
            self.max_spawn_depth,
            self.max_total_turns,
            self.required_verifier_quorum,
        )?;
        validate_excluded_model_set(&self.excluded_models)?;
        validate_non_zero_digest(self.baseline_tree_blake3, "dag_run baseline_tree_blake3")?;
        check_timestamp_non_negative(self.created_at_ms, "dag_run created_at_ms")?;
        Ok(())
    }
}

/// Validated DAG-run create intent before Forge supplies the source baseline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeDagRunCreateSpec {
    pub request_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub session_id: Uuid,
    pub baseline_member_id: Uuid,
    pub title: String,
    pub execution_plan: ExecutionPlanKind,
    pub staffing_policy: StaffingPolicyKind,
    pub max_members: u32,
    pub max_spawn_depth: u8,
    pub max_total_turns: u64,
    pub required_verifier_quorum: u32,
    pub excluded_models: BTreeSet<String>,
}

impl ForgeDagRunCreateSpec {
    pub(super) fn validate(&self) -> Result<(), OperationsError> {
        validate_dag_run_identity(self.request_id, self.workspace_id, &self.title)?;
        validate_dag_run_limits(
            self.max_members,
            self.max_spawn_depth,
            self.max_total_turns,
            self.required_verifier_quorum,
        )?;
        validate_excluded_model_set(&self.excluded_models)?;
        validate_non_nil_uuid(self.session_id, "dag_run Forge session_id")?;
        validate_non_nil_uuid(self.baseline_member_id, "dag_run baseline member_id")
    }

    pub(super) fn create_command(
        &self,
        baseline_commit_oid: DagRunCommitOid,
        baseline_tree_blake3: [u8; 32],
        created_at_ms: i64,
    ) -> CreateDagRunCommand {
        CreateDagRunCommand {
            request_id: self.request_id,
            workspace_id: self.workspace_id,
            title: self.title.clone(),
            execution_plan: self.execution_plan,
            staffing_policy: self.staffing_policy,
            max_members: self.max_members,
            max_spawn_depth: self.max_spawn_depth,
            max_total_turns: self.max_total_turns,
            required_verifier_quorum: self.required_verifier_quorum,
            excluded_models: self.excluded_models.clone(),
            baseline_commit_oid,
            baseline_tree_blake3,
            created_at_ms,
        }
    }
}

fn validate_excluded_model_set(excluded_models: &BTreeSet<String>) -> Result<(), OperationsError> {
    if excluded_models.len()
        > heterarchy_orchestration_policy::organization_governance::MAX_EXCLUDED_MODELS
        || excluded_models.iter().any(|model_id| {
            model_id.is_empty()
                || model_id.trim() != model_id
                || model_id.len()
                    > heterarchy_orchestration_policy::organization_governance::MAX_EXCLUDED_MODEL_ID_BYTES
                || model_id.chars().any(char::is_control)
        })
    {
        return Err(OperationsError::Bounds("dag_run excluded_models"));
    }
    Ok(())
}

/// Same-ID replay found during Forge-backed DAG-run create preflight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeDagRunCreatePreflight {
    pub(super) dag_run_id: Uuid,
    pub(super) replay: Option<DagRunRecord>,
}

impl ForgeDagRunCreatePreflight {
    #[must_use]
    pub const fn dag_run_id(&self) -> Uuid {
        self.dag_run_id
    }

    #[must_use]
    pub fn replay(&self) -> Option<&DagRunRecord> {
        self.replay.as_ref()
    }
}

fn validate_dag_run_identity(
    request_id: Uuid,
    workspace_id: WorkspaceId,
    title: &str,
) -> Result<(), OperationsError> {
    validate_non_nil_uuid(request_id, "dag_run request_id")?;
    validate_workspace_id(workspace_id)?;
    validate_title(title)
}

fn validate_dag_run_limits(
    max_members: u32,
    max_spawn_depth: u8,
    max_total_turns: u64,
    required_verifier_quorum: u32,
) -> Result<(), OperationsError> {
    if max_members == 0
        || usize::try_from(max_members).map_or(true, |count| count > MAX_DAG_RUN_MEMBERS)
    {
        return Err(OperationsError::Bounds("dag_run max_members"));
    }
    if max_spawn_depth > MAX_DAG_RUN_SPAWN_DEPTH {
        return Err(OperationsError::Bounds("dag_run max_spawn_depth"));
    }
    if !(1..=MAX_DAG_RUN_TOTAL_TURNS).contains(&max_total_turns) {
        return Err(OperationsError::Bounds("dag_run max_total_turns"));
    }
    if !(1..=MAX_DAG_RUN_VERIFIER_QUORUM).contains(&required_verifier_quorum)
        || required_verifier_quorum > max_members
    {
        return Err(OperationsError::Bounds("dag_run required_verifier_quorum"));
    }
    Ok(())
}

/// Command to add a member to an active DAG-run roster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddDagRunMemberCommand {
    pub member_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub roster_name: String,
    pub role_kind: DagRunRoleKind,
    pub parent_member_id: Option<Uuid>,
    pub workspace_mode: DagRunWorkspaceMode,
    pub worktree_path: Option<ForgeWorktreeRef>,
    pub identity: DagRunMemberIdentity,
    pub added_at_ms: i64,
}

impl AddDagRunMemberCommand {
    pub(super) fn validate(&self) -> Result<(), OperationsError> {
        validate_non_nil_uuid(self.member_id, "dag_run member_id")?;
        validate_workspace_id(self.workspace_id)?;
        validate_non_nil_uuid(self.dag_run_id, "dag_run_id")?;
        validate_roster_name(&self.roster_name)?;
        if let Some(parent_id) = self.parent_member_id {
            validate_non_nil_uuid(parent_id, "dag_run parent_member_id")?;
            if parent_id == self.member_id {
                return Err(OperationsError::Conflict("member cannot be its own parent"));
            }
        }
        self.identity.validate()?;
        check_timestamp_non_negative(self.added_at_ms, "dag_run added_at_ms")?;
        Ok(())
    }
}

/// Command to kill a member and cascade-cancel all descendant helpers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KillDagRunMemberCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub killed_at_ms: i64,
}

/// Command to append a structured event to `ops_dag_run_events`, allocate a per-run sequence,
/// and wake mentioned members.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostDagRunEventCommand {
    pub event_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub author: DagRunEventAuthor,
    pub body: String,
    pub created_at_ms: i64,
}

impl PostDagRunEventCommand {
    pub(super) fn validate(&self) -> Result<(), OperationsError> {
        validate_non_nil_uuid(self.event_id, "dag_run event_id")?;
        validate_workspace_id(self.workspace_id)?;
        validate_non_nil_uuid(self.dag_run_id, "dag_run_id")?;
        if let DagRunEventAuthor::Member(member_id) = self.author {
            validate_non_nil_uuid(member_id, "dag_run author_member_id")?;
        }
        validate_chat_text(&self.body)?;
        check_timestamp_non_negative(self.created_at_ms, "dag_run event created_at_ms")?;
        Ok(())
    }
}

/// Incremental event read query scoped to a DAG run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadDagRunEventsQuery {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub after_seq: Option<u64>,
    pub limit: usize,
}

/// Command to claim a bounded event batch and transition `WakeQueued -> Working`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimDagRunTurnCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub snapshot_id: Uuid,
    pub claimed_at_ms: i64,
}

/// Command to commit `committed_seen_seq = inflight_target_seq` upon clean turn completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteDagRunTurnCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub expected_snapshot_id: Uuid,
    pub output: Option<DagRunTurnOutput>,
    pub completed_at_ms: i64,
}

/// Command to release an in-flight turn on failure, timeout, quota exhaustion, or stop while preserving `committed_seen_seq`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FailOrSuspendDagRunTurnCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub expected_snapshot_id: Uuid,
    pub disposition: DagRunTurnFailureDisposition,
    pub consume_turn: bool,
    pub observed_at_ms: i64,
}

/// Command to rebind a `SuspendedQuota` member to a new `AgentProfileId` and requeue it cleanly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SwitchDagRunMemberProfileCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub expected_profile_id: AgentProfileId,
    pub new_profile_id: AgentProfileId,
    pub updated_at_ms: i64,
}

/// Command to record a converged candidate commit/tree/diff digest and transition to `CandidateReady`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordDagRunConvergenceCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub converged_commit_oid: DagRunCommitOid,
    pub converged_tree_blake3: [u8; 32],
    pub converged_diff_digest: [u8; 32],
    pub recorded_at_ms: i64,
}

/// Command to settle a DAG run after verifying the adversarial verifier quorum gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettleDagRunCommand {
    pub request_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub settled_at_ms: i64,
}
