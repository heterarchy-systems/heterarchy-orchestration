//! Organization Team governance HTTP wire shapes (organization slice 3):
//! recall and the PROVISIONAL successor election.
//!
//! Every response key is always serialized: nullable values as explicit
//! `null`, empty lists as `[]`. Organization-owned enums are UPPERCASE
//! labels. Request bodies reject unknown fields; identities are canonical
//! lowercase UUID strings.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::organization::OrganizationTeamLeadershipWire;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationRecallOpenRequest {
    pub request_id: String,
    pub motion_id: String,
    pub expected_leadership_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorElectionOpenRequest {
    pub request_id: String,
    pub motion_id: String,
    pub expected_leadership_revision: u64,
    pub nominee_participation_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationBallotRecordRequest {
    pub request_id: String,
    pub voter_participation_id: String,
    /// `YES` | `NO` | `ABSTAIN`.
    pub choice: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionCloseRequest {
    pub request_id: String,
    pub expected_leadership_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionTallyWire {
    pub yes_count: u64,
    pub no_count: u64,
    pub abstain_count: u64,
    pub absent_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionRosterEntryWire {
    pub participation_id: Uuid,
    pub profile_id: Uuid,
    pub joined_at_ms: i64,
    /// Still the JOINED membership frozen at open.
    pub joined: bool,
    /// `INCUMBENT` | `NOMINEE` | `MEMBER`.
    pub position: String,
    /// `TENURE` | `FINALIZED_PERFORMANCE` | `INELIGIBLE` | `EXCLUDED_INCUMBENT`.
    pub eligibility: String,
    pub performance_disposition_id: Option<Uuid>,
    pub accepted_weight: Option<u64>,
    pub obligation_weight: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionBallotWire {
    pub voter_participation_id: Uuid,
    pub voter_profile_id: Uuid,
    pub sequence: u64,
    pub choice: String,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionWire {
    pub motion_id: Uuid,
    pub organization_id: Uuid,
    pub team_id: Uuid,
    /// `RECALL` | `SUCCESSOR_ELECTION`.
    pub kind: String,
    /// `OPEN` | `CLOSED`.
    pub state: String,
    pub revision: u64,
    pub leadership_revision_at_open: u64,
    pub leadership_revision_after: Option<u64>,
    pub incumbent_participation_id: Option<Uuid>,
    pub incumbent_profile_id: Option<Uuid>,
    pub nominee_participation_id: Option<Uuid>,
    pub nominee_profile_id: Option<Uuid>,
    pub registered_member_count: u64,
    pub incumbent_included: bool,
    pub electorate_count: u64,
    pub required_quorum: u64,
    pub minimum_yes_votes: u64,
    pub opened_at_ms: i64,
    pub deadline_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub outcome: Option<String>,
    pub void_reason: Option<String>,
    pub lockout_until_ms: Option<i64>,
    /// `null` while `OPEN` and when `VOIDED`.
    pub tally: Option<OrganizationMotionTallyWire>,
    pub roster: Vec<OrganizationMotionRosterEntryWire>,
    pub ballots: Vec<OrganizationMotionBallotWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionSummaryWire {
    pub motion_id: Uuid,
    pub kind: String,
    pub state: String,
    pub outcome: Option<String>,
    pub void_reason: Option<String>,
    pub opened_at_ms: i64,
    pub deadline_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub lockout_until_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamGovernanceWire {
    pub open_motion: Option<OrganizationMotionSummaryWire>,
    /// The recall lockout still in force at the server read time.
    pub recall_locked_until_ms: Option<i64>,
}

/// Every governance POST answers with this body.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceResponse {
    pub motion: OrganizationMotionWire,
    /// The slice 1 Team leadership, read in the same transaction.
    pub leadership: OrganizationTeamLeadershipWire,
    pub replayed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationTeamGovernanceResponse {
    pub team_id: Uuid,
    pub leadership: OrganizationTeamLeadershipWire,
    pub governance: OrganizationTeamGovernanceWire,
    /// Newest first, at most 32.
    pub motions: Vec<OrganizationMotionSummaryWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionReadResponse {
    pub motion: OrganizationMotionWire,
}
