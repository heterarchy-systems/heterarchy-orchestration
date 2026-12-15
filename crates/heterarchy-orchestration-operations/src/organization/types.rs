//! Typed records, commands and failures of native profile-first Organizations.

use forge_domain::{TimestampMillis, WorkspaceId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::{OperationsError, TeamMemberRecord, TeamRecord, WorkspaceParticipationId};

/// Hard cap on Teams per Organization, RETIRED Teams included.
pub const MAX_ORGANIZATION_TEAMS: usize =
    heterarchy_orchestration_policy::organization_governance::MAX_WORKSPACE_TEAMS;
/// Hard cap on unique Agents per Organization, the Orchestrator included.
pub const MAX_ORGANIZATION_AGENTS: usize =
    heterarchy_orchestration_policy::organization_governance::MAX_WORKSPACE_LOGICAL_AGENTS;
/// Hard cap on members of one Organization Team.
pub const MAX_ORGANIZATION_TEAM_MEMBERS: usize =
    heterarchy_orchestration_policy::organization_governance::MAX_PROFILE_TEAM_MEMBERS;
/// Bound of one Organization list read.
pub const MAX_ORGANIZATIONS_PER_READ: usize = 256;
/// Maximum characters of an Organization display name.
pub const MAX_ORGANIZATION_DISPLAY_NAME_CHARS: usize = 128;
/// Maximum characters of an Organization purpose.
pub const MAX_ORGANIZATION_PURPOSE_CHARS: usize = 2_048;
/// Maximum characters of a free-text Organization Team member role label.
pub const MAX_ORGANIZATION_TEAM_ROLE_CHARS: usize = 64;

/// Identity of a native Organization. It shares the `workspace_id` key space
/// of the Team and participation tables but is never a Forge Workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrganizationId(Uuid);

impl OrganizationId {
    /// # Errors
    /// Rejects the nil identity.
    pub fn from_uuid(value: Uuid) -> Result<Self, OrganizationError> {
        if value.is_nil() {
            return Err(OrganizationError::InvalidInput("organization identity"));
        }
        Ok(Self(value))
    }

    #[must_use]
    pub const fn into_uuid(self) -> Uuid {
        self.0
    }

    /// The shared Team/participation storage key of this Organization.
    #[must_use]
    pub const fn scope(self) -> WorkspaceId {
        WorkspaceId::from_uuid(self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationState {
    Active,
    Archived,
}

impl OrganizationState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Archived => "ARCHIVED",
        }
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        match value {
            "ACTIVE" => Ok(Self::Active),
            "ARCHIVED" => Ok(Self::Archived),
            _ => Err(OperationsError::Corrupt("organization state")),
        }
    }
}

/// Durable native Organization registry record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationRecord {
    pub(super) organization_id: OrganizationId,
    pub(super) display_name: String,
    pub(super) purpose: String,
    pub(super) state: OrganizationState,
    pub(super) revision: u64,
    pub(super) orchestrator_profile_id: AgentProfileId,
    pub(super) orchestrator_participation_id: WorkspaceParticipationId,
    pub(super) created_at_ms: i64,
    pub(super) updated_at_ms: i64,
    pub(super) workspace_id: Option<WorkspaceId>,
}

impl OrganizationRecord {
    #[must_use]
    pub const fn organization_id(&self) -> OrganizationId {
        self.organization_id
    }

    #[must_use]
    pub fn display_name(&self) -> &str {
        &self.display_name
    }

    #[must_use]
    pub fn purpose(&self) -> &str {
        &self.purpose
    }

    #[must_use]
    pub const fn state(&self) -> OrganizationState {
        self.state
    }

    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    #[must_use]
    pub const fn orchestrator_profile_id(&self) -> AgentProfileId {
        self.orchestrator_profile_id
    }

    #[must_use]
    pub const fn orchestrator_participation_id(&self) -> WorkspaceParticipationId {
        self.orchestrator_participation_id
    }

    #[must_use]
    pub const fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }

    #[must_use]
    pub const fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms
    }

    /// Linked Workspace identity; `None` only for pre-P1 unlinked rows.
    #[must_use]
    pub const fn workspace_id(&self) -> Option<WorkspaceId> {
        self.workspace_id
    }
}

/// Running work and open governance that keep an Organization busy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OrganizationActivity {
    pub running_runs: u64,
    pub open_missions: u64,
    pub open_governance: u64,
    pub dispatched_turns: u64,
}

impl OrganizationActivity {
    #[must_use]
    pub const fn is_busy(self) -> bool {
        self.running_runs > 0
            || self.open_missions > 0
            || self.open_governance > 0
            || self.dispatched_turns > 0
    }

    /// Non-zero activity categories formatted for the `ORGANIZATION_BUSY` error message.
    #[must_use]
    pub fn busy_summary(self) -> String {
        let mut categories = Vec::with_capacity(4);
        if self.running_runs > 0 {
            categories.push(format!("runningRuns={}", self.running_runs));
        }
        if self.open_missions > 0 {
            categories.push(format!("openMissions={}", self.open_missions));
        }
        if self.open_governance > 0 {
            categories.push(format!("openGovernance={}", self.open_governance));
        }
        if self.dispatched_turns > 0 {
            categories.push(format!("dispatchedTurns={}", self.dispatched_turns));
        }
        categories.join(", ")
    }
}

/// The ACTIVE Organization linked to one Workspace with its activity, or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceOrganizationRead {
    pub workspace_id: WorkspaceId,
    pub organization: Option<OrganizationRecord>,
    pub activity: Option<OrganizationActivity>,
}

/// Used capacity of one Organization; limits are the module constants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationCapacity {
    pub teams_used: usize,
    pub agents_used: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationTeamLeadershipState {
    Leaderless,
    Active,
}

impl OrganizationTeamLeadershipState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Leaderless => "LEADERLESS",
            Self::Active => "ACTIVE",
        }
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        match value {
            "LEADERLESS" => Ok(Self::Leaderless),
            "ACTIVE" => Ok(Self::Active),
            _ => Err(OperationsError::Corrupt(
                "organization team leadership state",
            )),
        }
    }
}

/// Why the current Team leadership row has its present value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationTeamLeadershipBasis {
    Created,
    MeritSelected,
    Recalled,
    Successor,
    Vacated,
}

impl OrganizationTeamLeadershipBasis {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "CREATED",
            Self::MeritSelected => "MERIT_SELECTED",
            Self::Recalled => "RECALLED",
            Self::Successor => "SUCCESSOR",
            Self::Vacated => "VACATED",
        }
    }

    pub(super) fn decode(value: &str) -> Result<Self, OperationsError> {
        match value {
            "CREATED" => Ok(Self::Created),
            "MERIT_SELECTED" => Ok(Self::MeritSelected),
            "RECALLED" => Ok(Self::Recalled),
            "SUCCESSOR" => Ok(Self::Successor),
            "VACATED" => Ok(Self::Vacated),
            _ => Err(OperationsError::Corrupt(
                "organization team leadership basis",
            )),
        }
    }
}

/// The current Team Leader exists exactly when the state is `Active`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationTeamLeader {
    pub participation_id: WorkspaceParticipationId,
    pub profile_id: AgentProfileId,
}

/// Organization-owned Team leadership; never the session-bound legacy row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationTeamLeadership {
    pub(super) leader: Option<OrganizationTeamLeader>,
    pub(super) revision: u64,
    pub(super) basis: OrganizationTeamLeadershipBasis,
    pub(super) updated_at_ms: i64,
}

impl OrganizationTeamLeadership {
    #[must_use]
    pub const fn state(&self) -> OrganizationTeamLeadershipState {
        if self.leader.is_some() {
            OrganizationTeamLeadershipState::Active
        } else {
            OrganizationTeamLeadershipState::Leaderless
        }
    }

    #[must_use]
    pub const fn leader(&self) -> Option<OrganizationTeamLeader> {
        self.leader
    }

    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    #[must_use]
    pub const fn basis(&self) -> OrganizationTeamLeadershipBasis {
        self.basis
    }

    #[must_use]
    pub const fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms
    }
}

/// One Organization Team with its settings, leadership and joined members.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamView {
    pub(super) team: TeamRecord,
    pub(super) max_members: u8,
    pub(super) leadership: OrganizationTeamLeadership,
    pub(super) members: Vec<TeamMemberRecord>,
}

impl OrganizationTeamView {
    #[must_use]
    pub const fn team(&self) -> &TeamRecord {
        &self.team
    }

    #[must_use]
    pub const fn max_members(&self) -> u8 {
        self.max_members
    }

    #[must_use]
    pub const fn leadership(&self) -> &OrganizationTeamLeadership {
        &self.leadership
    }

    /// Only currently joined members, ordered by participation identity.
    #[must_use]
    pub fn members(&self) -> &[TeamMemberRecord] {
        &self.members
    }
}

/// One consistent Organization ledger snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationLedger {
    pub organization: OrganizationRecord,
    pub capacity: OrganizationCapacity,
    pub teams: Vec<OrganizationTeamView>,
}

/// Result of an Organization create or its exact replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationCreateReceipt {
    pub organization: OrganizationRecord,
    pub replayed: bool,
}

/// Result of an Organization archive or its exact replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationArchiveReceipt {
    pub organization: OrganizationRecord,
    pub replayed: bool,
}

/// Result of an Organization Team mutation or its exact replay. A replay
/// returns the current Team projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamReceipt {
    pub team: OrganizationTeamView,
    pub capacity: OrganizationCapacity,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateOrganizationCommand {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub workspace_id: WorkspaceId,
    pub display_name: String,
    pub purpose: String,
    pub orchestrator_profile_id: AgentProfileId,
    pub observed_at: TimestampMillis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArchiveOrganizationCommand {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub observed_at: TimestampMillis,
}

/// One existing global Agent Profile assigned to an Organization Team.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamMemberInput {
    pub profile_id: AgentProfileId,
    pub role: Option<String>,
    pub persona_skill_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateOrganizationTeamCommand {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub name: String,
    pub purpose: String,
    pub max_members: u8,
    pub members: Vec<OrganizationTeamMemberInput>,
    pub observed_at: TimestampMillis,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddOrganizationTeamMemberCommand {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub expected_team_revision: u64,
    pub member: OrganizationTeamMemberInput,
    pub observed_at: TimestampMillis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoveOrganizationTeamMemberCommand {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub expected_team_revision: u64,
    pub participation_id: WorkspaceParticipationId,
    pub observed_at: TimestampMillis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetireOrganizationTeamCommand {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub expected_team_revision: u64,
    pub observed_at: TimestampMillis,
}

/// Closed Organization domain failures. `ProfileNotFound` and
/// `TeamModelForbidden` are decided by the Runtime facade, which owns the
/// Agent Profile catalog; every other variant is decided by this module.
#[derive(Debug, thiserror::Error)]
pub enum OrganizationError {
    #[error("organization not found")]
    OrganizationNotFound,
    #[error("identity is not usable as a native organization")]
    ScopeConflict,
    #[error("workspace scope is not active")]
    WorkspaceScopeNotActive,
    #[error("workspace already has an active organization")]
    WorkspaceHasOrganization,
    #[error("organization is already archived")]
    OrganizationArchived,
    #[error("organization is busy: {}", .0.busy_summary())]
    OrganizationBusy(OrganizationActivity),
    #[error("organization is not linked to the run workspace")]
    ProjectMismatch,
    #[error("request id was already used for a different payload")]
    RequestIdReused,
    #[error("agent profile not found")]
    ProfileNotFound,
    #[error("organization team not found")]
    TeamNotFound,
    #[error("organization team member not found")]
    MemberNotFound,
    #[error("team identity is already used")]
    TeamIdConflict,
    #[error("organization team cap reached")]
    TeamCapReached,
    #[error("organization agent cap reached")]
    AgentCapReached,
    #[error("team member cap reached")]
    TeamMemberCapReached,
    #[error("a forming team needs at least two members")]
    TeamMinMembers,
    #[error("agent already has a home team in this organization")]
    HomeTeamConflict,
    #[error("the orchestrator may not be a team member")]
    OrchestratorMembershipForbidden,
    #[error("team member model is excluded by the organization model policy")]
    TeamModelForbidden,
    #[error("stale team revision")]
    StaleTeamRevision,
    #[error("team is not active")]
    TeamNotActive,
    #[error("invalid organization input: {0}")]
    InvalidInput(&'static str),
    #[error(transparent)]
    Mission(#[from] super::mission::OrganizationMissionRejection),
    #[error(transparent)]
    Governance(#[from] super::governance::OrganizationGovernanceRejection),
    #[error(transparent)]
    Operations(#[from] OperationsError),
}

impl From<crate::pg_db::Error> for OrganizationError {
    fn from(source: crate::pg_db::Error) -> Self {
        Self::Operations(OperationsError::Database(source))
    }
}
