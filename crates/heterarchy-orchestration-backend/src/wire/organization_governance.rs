//! Organization Team governance HTTP wire shapes: recall motions with the
//! agents' proceedings (opinions, ballot acts, exclusions, turns), recall
//! signals and the owner's recall review, and the merit-based successor
//! selection. Motion shapes keep their nominee fields so a legacy closed
//! successor election stays readable.
//!
//! Every response key is always serialized: nullable values as explicit
//! `null`, empty lists as `[]`. Organization-owned enums are UPPERCASE
//! labels. Request bodies reject unknown fields; identities are canonical
//! lowercase UUID strings.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::organization::{OrganizationTeamLeadershipWire, OrganizationWire};
use super::organization_orchestrator::OrchestratorDecisionWire;

/// `POST …/governance/recalls/open`: the owner asks the Team's agents to
/// vote on a recall.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationRecallOpenRequest {
    pub request_id: String,
    pub motion_id: String,
    pub expected_leadership_revision: u64,
    /// The owner's grounds, 1..=1000 characters after trimming, or `null`.
    /// The key is required.
    #[serde(deserialize_with = "Option::deserialize")]
    pub grounds: Option<String>,
}

/// `POST …/governance/advance`. The request carries no result or act
/// payload: the route only runs the steps that are due now. `requestId` is
/// validated and echoed, not stored: a repeated request just runs whatever
/// is due again.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceAdvanceRequest {
    pub request_id: String,
}

/// `POST …/governance/owner-decisions/{decisionId}/resolve`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationOwnerDecisionResolveRequest {
    pub request_id: String,
    /// `RETRY` | `KEEP_ORCHESTRATOR` for a stalled selection;
    /// `REINSTATE_VERIFIER` | `KEEP_ORCHESTRATOR` for an unavailable verifier;
    /// `KEEP` | `REPLACE` for a recall review.
    pub resolution: String,
}

/// What one `advance` opened.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceOpenedWire {
    /// `RECALL` (a motion id) | `SUCCESSOR_SELECTION` (a selection id) |
    /// `OWNER_DECISION` (a decision id).
    pub kind: String,
    pub id: Uuid,
}

/// What one `advance` decided.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceDecidedWire {
    /// `RECALL` | `SUCCESSOR_SELECTION`.
    pub kind: String,
    /// `RECALL`: `RECALLED` | `RETAINED` | `INVALIDATED` (a legacy operator
    /// motion closed at its deadline) | `VOIDED`. `SUCCESSOR_SELECTION`:
    /// `SELECTED` | `NOT_SELECTED` | `VOIDED`.
    pub outcome: String,
}

/// What one `advance` did, in the contract's order (release, signals,
/// recall, selection). Launched turns run asynchronously.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceAdvanceWire {
    pub request_id: Uuid,
    /// The small-team rule released the leader in this call.
    pub leader_released: bool,
    pub opened: Option<OrganizationGovernanceOpenedWire>,
    pub launched_turn_ids: Vec<Uuid>,
    pub skipped_turn_ids: Vec<Uuid>,
    pub decided: Option<OrganizationGovernanceDecidedWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceAdvanceResponse {
    pub advance: OrganizationGovernanceAdvanceWire,
    /// The Team governance read after the steps.
    pub governance: OrganizationTeamGovernanceResponse,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationOwnerDecisionResolveResponse {
    pub decision: OrganizationOwnerDecisionWire,
    pub replayed: bool,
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
    /// `RECALLED` | `RETAINED` | `INVALIDATED` | `ELECTED` |
    /// `NOT_ELECTED` | `NO_QUORUM` | `VOIDED`.
    pub outcome: Option<String>,
    /// `LEADERSHIP_CHANGED` | `NOMINEE_LEFT` | `TEAM_RETIRED` | `NOT_RUN`.
    pub void_reason: Option<String>,
    pub lockout_until_ms: Option<i64>,
    /// `null` while `OPEN` and when `VOIDED`.
    pub tally: Option<OrganizationMotionTallyWire>,
    pub roster: Vec<OrganizationMotionRosterEntryWire>,
    pub ballots: Vec<OrganizationMotionBallotWire>,
    /// `null` for a legacy operator motion.
    pub proceedings: Option<OrganizationRecallProceedingsWire>,
    /// In recording order.
    pub opinions: Vec<OrganizationRecallOpinionWire>,
    pub ballot_acts: Vec<OrganizationRecallBallotActWire>,
    pub exclusions: Vec<OrganizationRecallExclusionWire>,
    pub turns: Vec<OrganizationGovernanceTurnWire>,
    /// Recorded INVALID ballot acts; part of the tally's `absentCount`.
    pub invalid_count: u64,
}

/// A participant of a recall record with the name of its Agent Profile;
/// `displayName` is `null` when the profile name cannot be resolved.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationGovernanceNamedActorWire {
    pub participation_id: Uuid,
    pub profile_id: Uuid,
    pub display_name: Option<String>,
}

/// How an agent-driven recall runs.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationRecallProceedingsWire {
    /// `SIGNAL` | `OWNER_REQUEST`.
    pub origin: String,
    /// The signal of a `SIGNAL` recall.
    pub signal: Option<OrganizationRecallSignalWire>,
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
pub struct OrganizationRecallOpinionWire {
    pub author: OrganizationGovernanceNamedActorWire,
    pub turn_id: Uuid,
    pub opinion: String,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationRecallBallotActWire {
    pub voter: OrganizationGovernanceNamedActorWire,
    /// `null` for an INVALID act recorded by the system.
    pub turn_id: Option<Uuid>,
    /// `YES` | `NO` | `ABSTAIN` | `INVALID`.
    pub kind: String,
    pub reason: Option<String>,
    /// `MALFORMED_REPLY` | `NO_REPLY` | `ACTOR_SKIPPED`.
    pub invalid_code: Option<String>,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationRecallExclusionWire {
    pub member: OrganizationGovernanceNamedActorWire,
    /// `UNRESPONSIVE`.
    pub reason: String,
}

/// The facts of a `POOR_MISSION_RESULT` signal.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationRecallSignalFactsWire {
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
pub struct OrganizationRecallSignalWire {
    pub signal_id: Uuid,
    /// `POOR_MISSION_RESULT`.
    pub kind: String,
    /// The Mission whose result is the grounds.
    pub grounds_key: Uuid,
    pub leader_participation_id: Uuid,
    pub leadership_revision: u64,
    pub facts: OrganizationRecallSignalFactsWire,
    pub detected_at_ms: i64,
    /// `PENDING` | `OPENED` | `ESCALATED` | `COVERED` | `DISMISSED`.
    pub state: String,
    pub motion_id: Option<Uuid>,
    pub decision_id: Option<Uuid>,
    /// `RECALLED` | `RETAINED` | `KEPT` | `REPLACED` |
    /// `COVERED_BY_OPEN_RECALL` | `COVERED_BY_RETENTION` |
    /// `LEADERSHIP_CHANGED` | `TEAM_RETIRED` | `ORGANIZATION_ARCHIVED`.
    pub close_reason: Option<String>,
    pub retry_after_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
}

/// The cause and facts of an OPEN `RECALL_REVIEW` owner decision.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationRecallReviewWire {
    pub decision_id: Uuid,
    /// `RETAINED_BEFORE` | `TEAM_TOO_SMALL`.
    pub cause: String,
    pub leader_participation_id: Uuid,
    pub leadership_revision: u64,
    pub signal: OrganizationRecallSignalWire,
    /// The earlier retention of a `RETAINED_BEFORE` review: a SIGNAL recall
    /// closed RETAINED, or the owner's KEEP.
    pub prior_motion_id: Option<Uuid>,
    pub prior_decision_id: Option<Uuid>,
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
    /// The Team's OPEN owner decision of any kind, if any; everything here
    /// comes from one read.
    pub owner_decision: Option<OrganizationOwnerDecisionWire>,
    /// `NOT_APPLICABLE` | `NO_QUALIFIED_MEMBER` | `TEAM_TOO_SMALL` |
    /// `SELECTION_DUE` | `SELECTION_OPEN` | `WAITING_REOPEN` |
    /// `OWNER_DECISION_DUE` | `OWNER_DECISION_OPEN`. `OWNER_DECISION_DUE`:
    /// no verifier is available and the owner decision opens on the next
    /// driver step. `TEAM_TOO_SMALL`: fewer JOINED members than the leader
    /// line.
    pub successor_standing: String,
    /// Present exactly when `successor_standing` is `WAITING_REOPEN`.
    pub successor_waiting: Option<OrganizationSuccessorWaitingWire>,
    /// The fixed successor qualification thresholds.
    pub successor_policy: OrganizationSuccessorPolicyWire,
    /// Present exactly when `owner_decision` is an OPEN `RECALL_REVIEW`.
    pub owner_review: Option<OrganizationRecallReviewWire>,
    /// PENDING recall signals, oldest first.
    pub pending_signals: Vec<OrganizationRecallSignalWire>,
}

/// What a `WAITING_REOPEN` Team waits for.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorWaitingWire {
    /// `REOPEN_TIMER`: changed inputs or `reopen_at_ms` reopen.
    /// `ORCHESTRATOR_KEPT`: the owner kept the Orchestrator; no timer.
    pub reason: String,
    /// `None` when no timer applies.
    pub reopen_at_ms: Option<i64>,
}

/// Successor qualification: at least `min_accepted` accepted obligations,
/// `min_high_difficulty_accepted` of them rated `high_difficulty_stars` or
/// more out of `max_stars`, and a difficulty-weighted acceptance rate of at
/// least `min_rate_percent`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationSuccessorPolicyWire {
    pub min_accepted: u64,
    pub min_high_difficulty_accepted: u64,
    pub high_difficulty_stars: u64,
    pub min_rate_percent: u64,
    pub max_stars: u64,
    /// JOINED members a Team needs to have a leader (the leader included).
    pub min_members_for_leader: u64,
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

/// An owner decision of a Team; at most one is OPEN.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OrganizationOwnerDecisionWire {
    pub decision_id: Uuid,
    /// `SUCCESSOR_SELECTION_STALLED` | `VERIFIER_UNAVAILABLE` |
    /// `RECALL_REVIEW`.
    pub kind: String,
    /// `OPEN` | `RESOLVED` | `SUPERSEDED`.
    pub state: String,
    pub leadership_revision_at_open: u64,
    pub opening_selection_id: Option<Uuid>,
    pub opened_at_ms: i64,
    /// `RETRY` | `KEEP_ORCHESTRATOR` for a stalled selection;
    /// `REINSTATE_VERIFIER` | `KEEP_ORCHESTRATOR` for an unavailable verifier;
    /// `KEEP` | `REPLACE` for a recall review.
    pub resolution: Option<String>,
    pub closed_at_ms: Option<i64>,
    pub allowed_resolutions: Vec<String>,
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
    /// `SUCCESSOR_STATEMENT` | `SUCCESSOR_VERDICT` | `RECALL_OPINION` |
    /// `RECALL_BALLOT`.
    pub subject_kind: String,
    /// The selection (statement), the statement's turn (verdict) or the
    /// motion (recall turns).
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
    /// Times the turn went back to PENDING because its run never started
    /// (no attempt used); 0 when never released.
    pub release_count: u64,
    /// `CLI_BUSY` | `RUNNER_BUSY` | `RUNNER_UNREACHABLE` |
    /// `RUNNER_UNAVAILABLE`; `null` when never released.
    pub last_release_code: Option<String>,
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
    /// `LEADERSHIP_CHANGED` | `TEAM_RETIRED` | `TEAM_TOO_SMALL`.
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

/// One OPEN governance owner decision across all ACTIVE linked Organizations.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenOwnerDecisionItemWire {
    pub organization: OrganizationWire,
    pub team_id: Option<Uuid>,
    pub team_name: Option<String>,
    pub team_decision: Option<OrganizationOwnerDecisionWire>,
    pub review: Option<OrganizationRecallReviewWire>,
    pub leader: Option<OrganizationGovernanceNamedActorWire>,
    pub orchestrator_decision: Option<OrchestratorDecisionWire>,
}

/// `GET /internal/v1/organizations/owner-decisions/open`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenOwnerDecisionsResponse {
    pub decisions: Vec<OpenOwnerDecisionItemWire>,
}
