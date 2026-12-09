//! Organization Team governance HTTP wire shapes: recall motions and the
//! merit-based successor selection. Motion shapes keep their nominee fields
//! so a legacy closed successor election stays readable.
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
    /// `RECALL` | `SUCCESSOR_ELECTION` (legacy, read-only).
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
    pub open_selection: Option<OrganizationSuccessorSelectionSummaryWire>,
    pub owner_decision: Option<OrganizationOwnerDecisionWire>,
    /// `NOT_APPLICABLE` | `NO_QUALIFIED_MEMBER` | `SELECTION_DUE` |
    /// `SELECTION_OPEN` | `WAITING_REOPEN` | `OWNER_DECISION_OPEN`.
    pub successor_standing: String,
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
    /// Newest first, at most 32.
    pub selections: Vec<OrganizationSuccessorSelectionSummaryWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationMotionReadResponse {
    pub motion: OrganizationMotionWire,
}

/// A participant of a governance record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceActorWire {
    pub participation_id: Uuid,
    pub profile_id: Uuid,
}

/// The one OPEN owner decision of a Team.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationOwnerDecisionWire {
    pub decision_id: Uuid,
    /// `SUCCESSOR_SELECTION_STALLED` | `VERIFIER_UNAVAILABLE`.
    pub kind: String,
    /// `OPEN` | `RESOLVED` | `SUPERSEDED`.
    pub state: String,
    pub leadership_revision_at_open: u64,
    pub opening_selection_id: Option<Uuid>,
    pub opened_at_ms: i64,
    /// `RETRY` | `KEEP_ORCHESTRATOR` for a stalled selection;
    /// `REINSTATE_VERIFIER` | `KEEP_ORCHESTRATOR` for an unavailable verifier.
    pub resolution: Option<String>,
    pub closed_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorSelectionMemberWire {
    pub participation_id: Uuid,
    pub profile_id: Uuid,
    pub joined_at_ms: i64,
    pub accepted_count: u64,
    pub high_difficulty_accepted_count: u64,
    pub accepted_weight: u64,
    pub assigned_weight: u64,
    /// `EXCLUDED_INCUMBENT` | `NOT_EVALUABLE` | `BELOW_MINIMUM_WORK` |
    /// `NO_HIGH_DIFFICULTY_WORK` | `BELOW_MINIMUM_RATE`; `null` when qualified.
    pub disqualified_reason: Option<String>,
    /// Set at decide: `NOT_JOINED` | `NOT_QUALIFIED` | `DECLINED` |
    /// `INVALID` | `NO_STATEMENT` | `NOT_ACCEPTED` | `ACCEPTED`.
    pub standing: Option<String>,
    pub tied: bool,
    pub selected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorStatementSectionsWire {
    pub goal: String,
    pub plan: String,
    pub risks: String,
    pub handover: String,
    /// Cited Mission and obligation ids.
    pub citations: Vec<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorJudgmentWire {
    /// `GOAL` | `PLAN` | `RISKS` | `HANDOVER`.
    pub criterion: String,
    /// `MET` | `UNMET` | `UNOBSERVED`.
    pub judgment: String,
    pub evidence: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorStatementWire {
    pub turn_id: Uuid,
    pub candidate: OrganizationGovernanceActorWire,
    /// `VALID` | `DECLINED` | `INVALID`.
    pub state: String,
    /// `MISSING_SECTION` | `SECTION_OUT_OF_BOUNDS` | `BAD_CITATION` |
    /// `DECLINE_REASON_MISSING` | `MALFORMED_REPLY`.
    pub invalid_reason: Option<String>,
    pub decline_reason: Option<String>,
    pub sections: Option<OrganizationSuccessorStatementSectionsWire>,
    pub recorded_at_ms: i64,
    /// Empty until the verifier's act; then one per criterion.
    pub judgments: Vec<OrganizationSuccessorJudgmentWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceTurnWire {
    pub turn_id: Uuid,
    /// `SUCCESSOR_STATEMENT` | `SUCCESSOR_VERDICT`.
    pub subject_kind: String,
    pub subject_id: Uuid,
    pub actor: OrganizationGovernanceActorWire,
    pub attempt: u64,
    /// `PENDING` | `DISPATCHED` | `COMPLETED` | `MALFORMED` | `FAILED` |
    /// `SKIPPED` | `LOST` | `CANCELLED`.
    pub state: String,
    pub engine: Option<String>,
    pub model: Option<String>,
    pub run_id: Option<Uuid>,
    pub failure_code: Option<String>,
    pub created_at_ms: i64,
    pub finished_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorSelectionWire {
    pub selection_id: Uuid,
    pub organization_id: Uuid,
    pub team_id: Uuid,
    pub round: u64,
    /// `OPEN` | `CLOSED`.
    pub state: String,
    /// `STATEMENTS` | `VERIFICATION`.
    pub phase: String,
    pub leadership_revision_at_open: u64,
    pub leadership_revision_after: Option<u64>,
    pub excluded: Option<OrganizationGovernanceActorWire>,
    pub verifier: OrganizationGovernanceActorWire,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub verification_started_at_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
    /// `SELECTED` | `NOT_SELECTED` | `VOIDED`.
    pub outcome: Option<String>,
    /// `NO_ACCEPTED_CANDIDATE` | `EXACT_TIE`.
    pub not_selected_reason: Option<String>,
    /// `LEADERSHIP_CHANGED` | `TEAM_RETIRED`.
    pub void_reason: Option<String>,
    pub selected: Option<OrganizationGovernanceActorWire>,
    /// The member snapshot frozen at open.
    pub members: Vec<OrganizationSuccessorSelectionMemberWire>,
    pub statements: Vec<OrganizationSuccessorStatementWire>,
    pub turns: Vec<OrganizationGovernanceTurnWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorSelectionSummaryWire {
    pub selection_id: Uuid,
    pub round: u64,
    pub state: String,
    pub phase: String,
    pub outcome: Option<String>,
    pub not_selected_reason: Option<String>,
    pub void_reason: Option<String>,
    pub selected_participation_id: Option<Uuid>,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub closed_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorSelectionReadResponse {
    pub selection: OrganizationSuccessorSelectionWire,
}
