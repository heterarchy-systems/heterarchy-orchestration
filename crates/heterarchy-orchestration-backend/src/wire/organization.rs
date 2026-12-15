//! Native Organization HTTP wire shapes.
//!
//! Every response key is always serialized: nullable values as explicit
//! `null`, empty lists as `[]`. The nested Team and member shapes are the
//! existing [`TeamWire`] and [`TeamMemberWire`], unchanged. Request bodies
//! reject unknown fields; identities are canonical lowercase UUID strings.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::teams::{TeamMemberWire, TeamWire};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCreateRequest {
    pub request_id: String,
    pub organization_id: String,
    pub display_name: String,
    pub purpose: String,
    pub orchestrator_profile_id: String,
    /// The ACTIVE Workspace scope the Organization is permanently linked to.
    pub workspace_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationArchiveRequest {
    pub request_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamMemberRequest {
    pub profile_id: String,
    pub role: Option<String>,
    #[serde(default, rename = "personaSkillId")]
    pub persona_skill_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamCreateRequest {
    pub request_id: String,
    pub team_id: String,
    pub name: String,
    pub purpose: String,
    pub max_members: i64,
    pub members: Vec<OrganizationTeamMemberRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamMemberAddRequest {
    pub request_id: String,
    pub expected_team_revision: u64,
    pub profile_id: String,
    pub role: Option<String>,
    #[serde(default, rename = "personaSkillId")]
    pub persona_skill_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamMemberRemoveRequest {
    pub request_id: String,
    pub expected_team_revision: u64,
    pub participation_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamRetireRequest {
    pub request_id: String,
    pub expected_team_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationOrchestratorWire {
    pub profile_id: Uuid,
    pub participation_id: Uuid,
    pub display_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationWire {
    pub organization_id: Uuid,
    pub display_name: String,
    pub purpose: String,
    /// `ACTIVE` | `ARCHIVED`.
    pub state: String,
    pub revision: u64,
    pub orchestrator: OrganizationOrchestratorWire,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    /// Linked Workspace; `null` only for Organizations created before
    /// project-first. Once set it never changes.
    pub workspace_id: Option<Uuid>,
}

/// Running work and open governance that keep an Organization busy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationActivityWire {
    pub running_runs: u64,
    pub open_missions: u64,
    pub open_governance: u64,
    pub dispatched_turns: u64,
}

/// The ACTIVE Organization linked to one Workspace with its activity; both
/// are `null` together when the Workspace has none.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceOrganizationResponse {
    pub workspace_id: Uuid,
    pub organization: Option<OrganizationWire>,
    pub activity: Option<OrganizationActivityWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationArchiveResponse {
    pub organization: OrganizationWire,
    pub replayed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCapacityWire {
    pub teams_used: usize,
    pub teams_limit: usize,
    pub agents_used: usize,
    pub agents_limit: usize,
    pub team_members_limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamLeadershipWire {
    /// `LEADERLESS` | `ACTIVE`.
    pub state: String,
    pub leader_participation_id: Option<Uuid>,
    pub leader_profile_id: Option<Uuid>,
    pub revision: u64,
    /// `CREATED` | `MERIT_SELECTED` | `RECALLED` | `SUCCESSOR` | `VACATED`.
    pub basis: String,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamWire {
    /// The existing Team shape; its `workspaceId` carries the Organization id.
    pub team: TeamWire,
    pub max_members: u8,
    pub leadership: OrganizationTeamLeadershipWire,
    /// Only currently joined members.
    pub members: Vec<TeamMemberWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationCreateResponse {
    pub organization: OrganizationWire,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationListResponse {
    pub organizations: Vec<OrganizationWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationLedgerResponse {
    pub organization: OrganizationWire,
    pub capacity: OrganizationCapacityWire,
    pub teams: Vec<OrganizationTeamWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamResponse {
    pub team: OrganizationTeamWire,
    pub capacity: OrganizationCapacityWire,
    pub replayed: bool,
}
