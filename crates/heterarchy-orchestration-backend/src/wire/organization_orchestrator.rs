//! Organization-level governance HTTP wire shapes: the Orchestrator seat,
//! the team leaders' vote on replacing it, the selection rounds of its
//! successor and the owner's decisions. Shapes shared with the team recall
//! and the team successor selection (actors, turns, opinions, ballot acts,
//! exclusions, tally, statements, successor policy) are the ones of
//! `organization_governance`.
//!
//! Every response key is always serialized: nullable values as explicit
//! `null`, empty lists as `[]`. Enums are UPPERCASE labels. Request bodies
//! reject unknown fields; identities are canonical lowercase UUID strings.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::organization_governance::{
    OrganizationGovernanceActorWire, OrganizationGovernanceNamedActorWire,
    OrganizationGovernanceOpenedWire, OrganizationGovernanceTurnWire, OrganizationMotionTallyWire,
    OrganizationRecallBallotActWire, OrganizationRecallExclusionWire,
    OrganizationRecallOpinionWire, OrganizationSuccessorPolicyWire,
    OrganizationSuccessorStatementWire,
};

/// `POST …/governance/orchestrator-recall/open`: the owner asks the team
/// leaders to vote on replacing the Orchestrator.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorRecallOpenRequest {
    pub request_id: String,
    pub expected_seat_revision: u64,
    /// The owner's grounds, 1..=1000 characters after trimming, or `null`.
    /// The key is required.
    #[serde(deserialize_with = "Option::deserialize")]
    pub grounds: Option<String>,
}

/// `POST …/governance/owner-decisions/{decisionId}/resolve`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorDecisionResolveRequest {
    pub request_id: String,
    /// `KEEP` | `REPLACE` | `APPOINT` | `KEEP_CURRENT` | `RETRY`.
    pub resolution: String,
    /// The candidate to appoint: required for `APPOINT`, `null` otherwise.
    /// The key is required.
    #[serde(deserialize_with = "Option::deserialize")]
    pub participation_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorRetentionWire {
    /// `SIGNAL_VOTE` | `OWNER_KEEP` | `OWNER_KEEP_CURRENT`.
    pub source: String,
    /// The vote or the decision.
    pub id: Uuid,
    pub at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSeatWire {
    pub actor: OrganizationGovernanceNamedActorWire,
    /// The registry revision.
    pub seat_revision: u64,
    /// The Organization's creation or the end of the last ended seat.
    pub seated_at_ms: i64,
    /// `SEATED` | `REPLACEMENT_PENDING`.
    pub standing: String,
    pub retention: Option<OrchestratorRetentionWire>,
    pub verifier_mistakes: u64,
    pub verifier_baseline_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorPolicyWire {
    pub leader_count: u64,
    pub counted_leader_count: u64,
    pub vote_possible: bool,
    /// `null` exactly when no vote is possible.
    pub required_quorum: Option<u64>,
    pub minimum_yes: Option<u64>,
    pub opinions_window_ms: u64,
    pub ballots_window_ms: u64,
    pub verifier_mistakes_before_replacement: u64,
    pub failed_rounds_before_owner: u64,
    pub successor_policy: OrganizationSuccessorPolicyWire,
}

/// An ACTIVE team leader, in team order.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorLeaderWire {
    pub team_id: Uuid,
    pub team_name: String,
    pub leader: OrganizationGovernanceNamedActorWire,
    pub leadership_revision: u64,
    /// `COUNTED` | `UNRESPONSIVE`.
    pub standing: String,
    /// `OPEN_RECALL` | `OPEN_RECALL_REVIEW` | `UNRESPONSIVE`.
    pub candidate_block: Option<String>,
    /// `null` when qualified.
    pub disqualified_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorPoorDirectResultFactsWire {
    pub team_id: Uuid,
    pub team_name: Option<String>,
    pub leadership_revision: u64,
    pub mission_id: Uuid,
    pub disposition_id: Uuid,
    pub plan_id: Uuid,
    pub plan_revision: u64,
    pub accepted_stars: u64,
    pub total_stars: u64,
    pub obligations: u64,
    pub plan_started_at_ms: i64,
    pub decided_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorVerifierMistakeWire {
    pub selection_id: Uuid,
    pub team_id: Uuid,
    pub leader: OrganizationGovernanceNamedActorWire,
    pub selection_opened_at_ms: i64,
    /// `RECALLED` | `REPLACED`.
    pub fact: String,
    pub fact_id: Uuid,
    pub fact_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorStandingLostFactsWire {
    pub baseline_ms: i64,
    /// By fact time, then selection.
    pub mistakes: Vec<OrchestratorVerifierMistakeWire>,
}

/// The facts of a signal, by its `kind`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum OrchestratorSignalFactsWire {
    PoorDirectResult(OrchestratorPoorDirectResultFactsWire),
    VerifierStandingLost(OrchestratorStandingLostFactsWire),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSignalWire {
    pub signal_id: Uuid,
    /// `POOR_DIRECT_RESULT` | `VERIFIER_STANDING_LOST`.
    pub kind: String,
    pub grounds_key: Uuid,
    pub seat_revision: u64,
    pub orchestrator_participation_id: Uuid,
    pub facts: OrchestratorSignalFactsWire,
    pub detected_at_ms: i64,
    /// `PENDING` | `OPENED` | `ESCALATED` | `COVERED` | `DISMISSED`.
    pub state: String,
    pub motion_id: Option<Uuid>,
    pub decision_id: Option<Uuid>,
    pub close_reason: Option<String>,
    pub retry_after_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorReplacementClosedByWire {
    /// `SELECTION` | `OWNER_DECISION`.
    pub kind: String,
    pub id: Uuid,
}

/// The current seat's PENDING replacement, else its latest.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorReplacementWire {
    pub replacement_id: Uuid,
    pub seat_revision: u64,
    /// `PENDING` | `SEATED` | `KEPT`.
    pub state: String,
    /// `MOTION` | `OWNER_DECISION`.
    pub cause_kind: String,
    pub cause_id: Uuid,
    pub failed_rounds: u64,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub closed_by: Option<OrchestratorReplacementClosedByWire>,
}

/// A team leader frozen when the vote opened.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorElectorWire {
    pub elector: OrganizationGovernanceNamedActorWire,
    pub team_id: Uuid,
    pub team_name: Option<String>,
    pub leadership_revision_at_open: u64,
    /// `COUNTED` | `UNRESPONSIVE`.
    pub standing: String,
    /// Read now; display only.
    pub still_leader: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorProceedingsWire {
    /// `SIGNAL` | `OWNER_REQUEST`.
    pub origin: String,
    pub signal: Option<OrchestratorSignalWire>,
    pub owner_grounds: Option<String>,
    /// `OPINIONS` | `BALLOTS`.
    pub phase: String,
    pub opinions_deadline_ms: i64,
    pub ballots_deadline_ms: i64,
    pub ballots_started_at_ms: Option<i64>,
    /// `NOT_RUN`.
    pub void_cause: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorMotionWire {
    pub motion_id: Uuid,
    pub organization_id: Uuid,
    pub seat_revision: u64,
    pub subject: OrganizationGovernanceNamedActorWire,
    /// `OPEN` | `CLOSED`.
    pub state: String,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    /// COUNTED electors.
    pub electorate_count: u64,
    pub required_quorum: u64,
    pub minimum_yes: u64,
    /// `REPLACE` | `RETAINED` | `VOIDED`.
    pub outcome: Option<String>,
    /// `NOT_RUN` | `ORGANIZATION_ARCHIVED`.
    pub void_reason: Option<String>,
    /// Non-null exactly when CLOSED and not VOIDED.
    pub tally: Option<OrganizationMotionTallyWire>,
    pub invalid_count: u64,
    pub electorate: Vec<OrchestratorElectorWire>,
    pub proceedings: OrchestratorProceedingsWire,
    pub opinions: Vec<OrganizationRecallOpinionWire>,
    pub ballot_acts: Vec<OrganizationRecallBallotActWire>,
    pub exclusions: Vec<OrganizationRecallExclusionWire>,
    pub turns: Vec<OrganizationGovernanceTurnWire>,
}

/// A team leader frozen at a round's open, with what the round made of it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSelectionMemberWire {
    pub leader: OrganizationGovernanceNamedActorWire,
    pub team_id: Uuid,
    pub team_name: String,
    pub leadership_revision_at_open: u64,
    pub joined_at_ms: i64,
    pub accepted_count: u64,
    pub high_difficulty_accepted_count: u64,
    pub accepted_weight: u64,
    pub assigned_weight: u64,
    pub disqualified_reason: Option<String>,
    /// `ELIGIBLE` | `OPEN_RECALL` | `OPEN_RECALL_REVIEW` | `UNRESPONSIVE`.
    pub eligibility: String,
    /// `DECLINED_EARLIER` | `VERIFIED_EARLIER`.
    pub fixed_role: Option<String>,
    /// `STOOD` | `DECLINED` | `INVALID` | `NOT_RUN` | `PENDING`.
    pub candidacy: Option<String>,
    /// `NOT_QUALIFIED` | `DECLINED` | `EARLIER_ROUND`.
    pub verifier_pool: Option<String>,
    pub may_verify: Option<bool>,
    /// `ACCEPTED` | `NOT_ACCEPTED` | `DROPPED`.
    pub result: Option<String>,
    pub rank: Option<u64>,
    pub tied: bool,
    pub selected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSelectionWire {
    pub selection_id: Uuid,
    pub organization_id: Uuid,
    pub replacement_id: Uuid,
    pub seat_revision: u64,
    pub round: u64,
    /// `OPEN` | `CLOSED`.
    pub state: String,
    /// `STATEMENTS` | `VERIFICATION`.
    pub phase: String,
    /// Chosen after the statements.
    pub verifier: Option<OrganizationGovernanceNamedActorWire>,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub verification_started_at_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
    /// `SELECTED` | `NOT_SELECTED` | `VOIDED`.
    pub outcome: Option<String>,
    /// `NO_STANDING_CANDIDATE` | `NO_ACCEPTED_CANDIDATE` | `EXACT_TIE` |
    /// `CANDIDATES_DROPPED` | `REFERRED_TO_OWNER`.
    pub not_selected_reason: Option<String>,
    /// `NOT_RUN` | `ORGANIZATION_ARCHIVED`.
    pub void_reason: Option<String>,
    pub selected: Option<OrganizationGovernanceNamedActorWire>,
    /// `null` while OPEN.
    pub counts_as_failed_round: Option<bool>,
    pub members: Vec<OrchestratorSelectionMemberWire>,
    pub statements: Vec<OrganizationSuccessorStatementWire>,
    pub turns: Vec<OrganizationGovernanceTurnWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorReviewWire {
    pub signal: Option<OrchestratorSignalWire>,
    pub owner_grounds: Option<String>,
    /// The earlier vote that retained the seat, in full.
    pub prior_motion: Option<OrchestratorMotionWire>,
    pub prior_decision_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorAppointmentCandidateWire {
    pub member: OrchestratorSelectionMemberWire,
    pub statement: OrganizationSuccessorStatementWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorAppointmentWire {
    pub selection_id: Uuid,
    /// In rank order.
    pub candidates: Vec<OrchestratorAppointmentCandidateWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorStalledWire {
    pub failed_rounds: u64,
    pub last_selection_id: Option<Uuid>,
}

/// An owner decision on the Orchestrator; exactly the detail matching
/// `kind` is non-null.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorDecisionWire {
    pub decision_id: Uuid,
    /// `ORCHESTRATOR_REVIEW` | `ORCHESTRATOR_APPOINTMENT` |
    /// `ORCHESTRATOR_SELECTION_STALLED`.
    pub kind: String,
    pub cause: String,
    /// `OPEN` | `RESOLVED` | `SUPERSEDED`.
    pub state: String,
    pub seat_revision: u64,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub resolution: Option<String>,
    pub appointed: Option<OrganizationGovernanceNamedActorWire>,
    pub counts_as_retention: Option<bool>,
    pub allowed_resolutions: Vec<String>,
    pub review: Option<OrchestratorReviewWire>,
    pub appointment: Option<OrchestratorAppointmentWire>,
    pub stalled: Option<OrchestratorStalledWire>,
}

/// An ended seat.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSeatHistoryWire {
    pub seat_revision: u64,
    pub actor: OrganizationGovernanceNamedActorWire,
    pub seated_at_ms: i64,
    pub ended_at_ms: i64,
    /// `CREATED` | `SELECTED` | `OWNER_APPOINTED`.
    pub basis: String,
    pub basis_ref: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorMotionSummaryWire {
    pub motion_id: Uuid,
    pub seat_revision: u64,
    pub origin: String,
    pub outcome: String,
    pub void_reason: Option<String>,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSelectionSummaryWire {
    pub selection_id: Uuid,
    pub replacement_id: Uuid,
    pub seat_revision: u64,
    pub round: u64,
    pub outcome: String,
    pub not_selected_reason: Option<String>,
    pub void_reason: Option<String>,
    pub selected_participation_id: Option<Uuid>,
    pub counts_as_failed_round: bool,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorDecisionSummaryWire {
    pub decision_id: Uuid,
    pub kind: String,
    pub cause: String,
    /// `RESOLVED` | `SUPERSEDED`.
    pub state: String,
    pub resolution: Option<String>,
    pub counts_as_retention: Option<bool>,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

/// Closed records, newest first, at most 32 of each.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorHistoryWire {
    pub seats: Vec<OrchestratorSeatHistoryWire>,
    pub motions: Vec<OrchestratorMotionSummaryWire>,
    pub selections: Vec<OrchestratorSelectionSummaryWire>,
    pub decisions: Vec<OrchestratorDecisionSummaryWire>,
}

/// `GET …/governance`: the Organization's Orchestrator governance from one
/// read. At most one of `motion`, `selection`, `ownerDecision` is non-null.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorGovernanceResponse {
    pub organization_id: Uuid,
    pub orchestrator: OrchestratorSeatWire,
    pub policy: OrchestratorPolicyWire,
    pub leaders: Vec<OrchestratorLeaderWire>,
    /// PENDING signals, oldest first.
    pub pending_signals: Vec<OrchestratorSignalWire>,
    pub replacement: Option<OrchestratorReplacementWire>,
    pub motion: Option<OrchestratorMotionWire>,
    pub selection: Option<OrchestratorSelectionWire>,
    pub owner_decision: Option<OrchestratorDecisionWire>,
    pub history: OrchestratorHistoryWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorRecallOpenResponse {
    /// `MOTION` | `OWNER_DECISION`.
    pub opened: OrganizationGovernanceOpenedWire,
    pub governance: OrchestratorGovernanceResponse,
    pub replayed: bool,
}

/// What one `advance` decided.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorDecidedWire {
    /// `MOTION` | `SELECTION`.
    pub kind: String,
    pub id: Uuid,
    /// `REPLACE` | `RETAINED` | `VOIDED` for a vote; `SELECTED` |
    /// `NOT_SELECTED` | `VOIDED` for a round.
    pub outcome: String,
}

/// The Orchestrator one `advance` seated.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSeatedWire {
    pub seat_revision: u64,
    pub actor: OrganizationGovernanceActorWire,
}

/// What one Organization-level `advance` did. Launched turns run
/// asynchronously.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorAdvanceWire {
    pub request_id: Uuid,
    /// `MOTION` | `SELECTION` | `OWNER_DECISION`.
    pub opened: Option<OrganizationGovernanceOpenedWire>,
    pub launched_turn_ids: Vec<Uuid>,
    pub skipped_turn_ids: Vec<Uuid>,
    pub decided: Option<OrchestratorDecidedWire>,
    pub seated: Option<OrchestratorSeatedWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorAdvanceResponse {
    pub advance: OrchestratorAdvanceWire,
    /// The governance read after the steps.
    pub governance: OrchestratorGovernanceResponse,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorMotionReadResponse {
    pub motion: OrchestratorMotionWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorSelectionReadResponse {
    pub selection: OrchestratorSelectionWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrchestratorDecisionResolveResponse {
    pub decision: OrchestratorDecisionWire,
    pub replayed: bool,
}
