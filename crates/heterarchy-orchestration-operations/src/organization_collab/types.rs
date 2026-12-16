//! Domain-agnostic typed records, commands, bounds, and fail-closed errors
//! for 2-tier Organization collaboration sessions.

use forge_domain::WorkspaceId;
use thiserror::Error;
use uuid::Uuid;

use crate::OperationsError;
use crate::dag_run::DagRunState;
use crate::organization::OrganizationId;

/// Default peer rejection round budget before escalating to owner / CEO arbitration.
pub const DEFAULT_MAX_PEER_REJECTION_ROUNDS: u8 = 2;
/// Hard upper bound on peer rejection rounds per collaboration session.
pub const MAX_PEER_REJECTION_ROUNDS: u8 = 4;
/// Default number of collaboration sessions returned by a list query.
pub const DEFAULT_ORG_COLLAB_LIST_LIMIT: usize = 20;
/// Maximum number of collaboration sessions returned by one list query.
pub const MAX_ORG_COLLAB_LIST_LIMIT: usize = 100;
/// Maximum number of participating teams selected for one collaboration session.
pub const MAX_ORG_COLLAB_SELECTED_TEAMS: usize = 16;
/// Maximum byte length of a collaboration session title.
pub const MAX_ORG_COLLAB_TITLE_BYTES: usize = 256;
/// Maximum byte length of a collaboration session prompt or packet markdown body.
pub const MAX_ORG_COLLAB_BODY_BYTES: usize = 65_536;
/// Maximum byte length of a packet summary, reason, risk note, or decision request.
pub const MAX_ORG_COLLAB_SUMMARY_BYTES: usize = 2_048;
/// Maximum byte length of a unit display name or team name.
pub const MAX_ORG_COLLAB_DISPLAY_NAME_BYTES: usize = 128;
/// Maximum byte length of a worktree reference path.
pub const MAX_ORG_COLLAB_WORKTREE_REF_BYTES: usize = 4_096;
/// Maximum byte length of a commit/snapshot OID.
pub const MAX_ORG_COLLAB_COMMIT_OID_BYTES: usize = 128;
/// Maximum byte length of serialized `acceptance_criteria_json`.
pub const MAX_ORG_COLLAB_ACCEPTANCE_JSON_BYTES: usize = 16_384;

/// How participating teams were chosen for a 2-tier collaboration session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationCollabSelectionMode {
    CeoAutonomous,
    ExplicitTeams,
}

impl OrganizationCollabSelectionMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CeoAutonomous => "CEO_AUTONOMOUS",
            Self::ExplicitTeams => "EXPLICIT_TEAMS",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "CEO_AUTONOMOUS" => Some(Self::CeoAutonomous),
            "EXPLICIT_TEAMS" => Some(Self::ExplicitTeams),
            _ => None,
        }
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        Self::parse(value).ok_or(OperationsError::Corrupt("org collab selection_mode"))
    }
}

/// Lifecycle state of one 2-tier Organization collaboration session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationCollabState {
    Planning,
    Active,
    HumanReview,
    Settled,
    Failed,
    Aborted,
}

impl OrganizationCollabState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Planning => "PLANNING",
            Self::Active => "ACTIVE",
            Self::HumanReview => "HUMAN_REVIEW",
            Self::Settled => "SETTLED",
            Self::Failed => "FAILED",
            Self::Aborted => "ABORTED",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "PLANNING" => Some(Self::Planning),
            "ACTIVE" => Some(Self::Active),
            "HUMAN_REVIEW" => Some(Self::HumanReview),
            "SETTLED" => Some(Self::Settled),
            "FAILED" => Some(Self::Failed),
            "ABORTED" => Some(Self::Aborted),
            _ => None,
        }
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Settled | Self::Failed | Self::Aborted)
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        Self::parse(value).ok_or(OperationsError::Corrupt("org collab state"))
    }
}

/// Audience-separated external collaboration packet classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationCollabPacketKind {
    CeoDispatch,
    ExecutiveReport,
    PeerHandoff,
    PeerRejection,
    CeoArbitration,
}

impl OrganizationCollabPacketKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CeoDispatch => "CEO_DISPATCH",
            Self::ExecutiveReport => "EXECUTIVE_REPORT",
            Self::PeerHandoff => "PEER_HANDOFF",
            Self::PeerRejection => "PEER_REJECTION",
            Self::CeoArbitration => "CEO_ARBITRATION",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "CEO_DISPATCH" => Some(Self::CeoDispatch),
            "EXECUTIVE_REPORT" => Some(Self::ExecutiveReport),
            "PEER_HANDOFF" => Some(Self::PeerHandoff),
            "PEER_REJECTION" => Some(Self::PeerRejection),
            "CEO_ARBITRATION" => Some(Self::CeoArbitration),
            _ => None,
        }
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        Self::parse(value).ok_or(OperationsError::Corrupt("org collab packet_kind"))
    }
}

/// Sender or recipient organizational unit kind for an external packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationCollabUnitKind {
    Orchestrator,
    Team,
}

impl OrganizationCollabUnitKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Orchestrator => "ORCHESTRATOR",
            Self::Team => "TEAM",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "ORCHESTRATOR" => Some(Self::Orchestrator),
            "TEAM" => Some(Self::Team),
            _ => None,
        }
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        Self::parse(value).ok_or(OperationsError::Corrupt("org collab unit_kind"))
    }
}

/// Why the CEO exercised delegated sign-off authority under `ceo_full_delegation = true`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelegatedDecisionTriggerReason {
    PeerRejectionBudgetExhausted,
    CrossTeamVetoDeadlock,
    FinalCollabSignOff,
}

impl DelegatedDecisionTriggerReason {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PeerRejectionBudgetExhausted => "PEER_REJECTION_BUDGET_EXHAUSTED",
            Self::CrossTeamVetoDeadlock => "CROSS_TEAM_VETO_DEADLOCK",
            Self::FinalCollabSignOff => "FINAL_COLLAB_SIGN_OFF",
        }
    }

    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "PEER_REJECTION_BUDGET_EXHAUSTED" => Some(Self::PeerRejectionBudgetExhausted),
            "CROSS_TEAM_VETO_DEADLOCK" => Some(Self::CrossTeamVetoDeadlock),
            "FINAL_COLLAB_SIGN_OFF" => Some(Self::FinalCollabSignOff),
            _ => None,
        }
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        Self::parse(value).ok_or(OperationsError::Corrupt("org collab trigger_reason"))
    }
}

/// Durable 2-tier Organization collaboration session record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationCollabSessionRecord {
    pub collab_session_id: Uuid,
    pub organization_id: OrganizationId,
    pub workspace_id: WorkspaceId,
    pub request_id: Uuid,
    pub title: String,
    pub prompt: String,
    pub selection_mode: OrganizationCollabSelectionMode,
    pub selected_team_ids: Vec<Uuid>,
    pub ceo_full_delegation: bool,
    pub max_peer_rejection_rounds: u8,
    pub peer_rejection_count: u8,
    pub state: OrganizationCollabState,
    pub human_review_reason: Option<String>,
    pub owner_inbox_item_id: Option<Uuid>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Durable mapping from a collaboration session ordinal to a staffed child team `DagRun`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationCollabTeamRunRecord {
    pub collab_session_id: Uuid,
    pub team_run_ordinal: u32,
    pub team_id: Uuid,
    pub team_name: String,
    pub dag_run_id: Uuid,
    pub attempt_round: u32,
    pub run_state: DagRunState,
    pub worktree_ref: Option<String>,
    pub promoted_commit_oid: Option<String>,
    pub started_at_ms: i64,
    pub settled_at_ms: Option<i64>,
}

/// Durable audience-separated external packet recorded during a 2-tier collaboration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationCollabPacketRecord {
    pub packet_id: Uuid,
    pub collab_session_id: Uuid,
    pub seq: u64,
    pub packet_kind: OrganizationCollabPacketKind,
    pub source_dag_run_id: Option<Uuid>,
    pub from_unit_kind: OrganizationCollabUnitKind,
    pub from_team_id: Option<Uuid>,
    pub from_display_name: String,
    pub to_unit_kind: OrganizationCollabUnitKind,
    pub to_team_id: Option<Uuid>,
    pub to_display_name: String,
    pub summary: String,
    pub body_markdown: String,
    pub decision_request: Option<String>,
    pub risk_and_status: Option<String>,
    pub acceptance_criteria: Vec<String>,
    pub worktree_snapshot_oid: Option<String>,
    pub created_at_ms: i64,
}

/// Durable receipt proving CEO delegated arbitration or sign-off under `ceo_full_delegation = true`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationCollabDelegationReceiptRecord {
    pub receipt_id: Uuid,
    pub collab_session_id: Uuid,
    pub seq: u64,
    pub trigger_reason: DelegatedDecisionTriggerReason,
    pub decision_summary: String,
    pub rationale_markdown: String,
    pub within_workspace_sandbox: bool,
    pub recorded_at_ms: i64,
}

/// Result of creating a collaboration session or replaying an exact `(organization_id, request_id)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationCollabCreateReceipt {
    pub session: OrganizationCollabSessionRecord,
    pub replayed: bool,
}

/// Full single-snapshot inspection of one 2-tier collaboration session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationCollabInspection {
    pub session: OrganizationCollabSessionRecord,
    pub team_runs: Vec<OrganizationCollabTeamRunRecord>,
    pub packets: Vec<OrganizationCollabPacketRecord>,
    pub delegated_receipts: Vec<OrganizationCollabDelegationReceiptRecord>,
}

/// Command to create (or idempotently replay) a 2-tier Organization collaboration session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateOrganizationCollabSessionCommand {
    pub collab_session_id: Uuid,
    pub organization_id: OrganizationId,
    pub workspace_id: WorkspaceId,
    pub request_id: Uuid,
    pub title: String,
    pub prompt: String,
    pub selection_mode: OrganizationCollabSelectionMode,
    pub selected_team_ids: Vec<Uuid>,
    pub ceo_full_delegation: bool,
    pub max_peer_rejection_rounds: u8,
    pub created_at_ms: i64,
}

/// Command to transition a collaboration session's lifecycle state and counters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransitionOrganizationCollabSessionCommand {
    pub organization_id: OrganizationId,
    pub collab_session_id: Uuid,
    pub next_state: OrganizationCollabState,
    pub peer_rejection_count: Option<u8>,
    pub human_review_reason: Option<String>,
    pub owner_inbox_item_id: Option<Uuid>,
    pub updated_at_ms: i64,
}

/// Command to link a staffed child `(organization_id, team_id)` `DagRun` to a collaboration session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordOrganizationCollabTeamRunCommand {
    pub organization_id: OrganizationId,
    pub collab_session_id: Uuid,
    pub team_id: Uuid,
    pub team_name: String,
    pub dag_run_id: Uuid,
    pub attempt_round: u32,
    pub worktree_ref: Option<String>,
    pub started_at_ms: i64,
}

/// Command to settle a child team run with its verified promoted commit/snapshot OID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleOrganizationCollabTeamRunCommand {
    pub collab_session_id: Uuid,
    pub team_run_ordinal: u32,
    pub promoted_commit_oid: Option<String>,
    pub settled_at_ms: i64,
}

/// Command to append one official external collaboration packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendOrganizationCollabPacketCommand {
    pub packet_id: Uuid,
    pub collab_session_id: Uuid,
    pub packet_kind: OrganizationCollabPacketKind,
    pub source_dag_run_id: Option<Uuid>,
    pub from_unit_kind: OrganizationCollabUnitKind,
    pub from_team_id: Option<Uuid>,
    pub from_display_name: String,
    pub to_unit_kind: OrganizationCollabUnitKind,
    pub to_team_id: Option<Uuid>,
    pub to_display_name: String,
    pub summary: String,
    pub body_markdown: String,
    pub decision_request: Option<String>,
    pub risk_and_status: Option<String>,
    pub acceptance_criteria: Vec<String>,
    pub worktree_snapshot_oid: Option<String>,
    pub created_at_ms: i64,
}

/// Command to append one CEO delegated decision receipt (strictly requires `ceo_full_delegation = true`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendOrganizationCollabDelegationReceiptCommand {
    pub receipt_id: Uuid,
    pub collab_session_id: Uuid,
    pub trigger_reason: DelegatedDecisionTriggerReason,
    pub decision_summary: String,
    pub rationale_markdown: String,
    pub within_workspace_sandbox: bool,
    pub recorded_at_ms: i64,
}

/// Fail-closed domain rejections for 2-tier Organization collaboration persistence.
#[derive(Debug, Error)]
pub enum OrganizationCollabError {
    #[error("invalid organization collaboration input: {0}")]
    InvalidInput(&'static str),
    #[error("organization not found or not active")]
    OrganizationNotFound,
    #[error("organization is not linked to the requested workspace")]
    ProjectMismatch,
    #[error("collaboration session not found")]
    SessionNotFound,
    #[error("collaboration team run not found")]
    TeamRunNotFound,
    #[error("request id was already used with a different collaboration payload")]
    RequestIdReused,
    #[error("invalid collaboration session state transition: {0}")]
    InvalidStateTransition(&'static str),
    #[error("dag run is not bound to this organization and team in ops_org_dag_run_staffing")]
    UnstaffedTeamDagRun,
    #[error("ceo_full_delegation is disabled; delegated decision receipts are forbidden")]
    DelegationNotAuthorized,
    #[error("delegated decision exceeds configured workspace sandbox permissions")]
    OutsideWorkspaceSandbox,
    #[error(transparent)]
    Operations(#[from] OperationsError),
}
