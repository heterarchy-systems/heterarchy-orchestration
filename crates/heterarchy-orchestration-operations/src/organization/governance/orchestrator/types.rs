//! Labels, read models, commands and driver-facing values of the
//! Orchestrator's replacement. Participants carry their profile; display
//! names of profiles are resolved by the reader, Team names here at read
//! time.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{OperationsError, WorkspaceParticipationId};

use super::super::super::types::OrganizationId;
use super::super::recall::{
    RecallBallotActView, RecallExclusionView, RecallOpinionView, RecallOrigin, RecallPhase,
    RecallVoidCause,
};
use super::super::succession::{
    DisqualifiedReason, OwnerDecisionState, SelectionOutcome, SelectionPhase, SelectionState,
    SuccessorStatementView, SuccessorTurnView,
};
use super::super::types::{MotionParticipant, MotionState, MotionTally};

/// History entries of each kind returned by one read, newest first.
pub const MAX_ORCHESTRATOR_HISTORY: usize = 32;

label_enum!(OrchestratorSignalKind {
    PoorDirectResult => "POOR_DIRECT_RESULT",
    VerifierStandingLost => "VERIFIER_STANDING_LOST",
});

label_enum!(OrchestratorSignalState {
    Pending => "PENDING",
    Opened => "OPENED",
    Escalated => "ESCALATED",
    Covered => "COVERED",
    Dismissed => "DISMISSED",
});

label_enum!(OrchestratorSignalCloseReason {
    Replaced => "REPLACED",
    Retained => "RETAINED",
    Kept => "KEPT",
    CoveredByOpenVote => "COVERED_BY_OPEN_VOTE",
    CoveredByRetention => "COVERED_BY_RETENTION",
    CoveredByReplacement => "COVERED_BY_REPLACEMENT",
    SeatChanged => "SEAT_CHANGED",
    OrganizationArchived => "ORGANIZATION_ARCHIVED",
});

label_enum!(OrchestratorMotionOutcome {
    Replace => "REPLACE",
    Retained => "RETAINED",
    Voided => "VOIDED",
});

label_enum!(
    /// Why an Orchestrator vote or round was voided.
    OrchestratorVoidReason {
        NotRun => "NOT_RUN",
        OrganizationArchived => "ORGANIZATION_ARCHIVED",
    }
);

label_enum!(ElectorStanding {
    Counted => "COUNTED",
    Unresponsive => "UNRESPONSIVE",
});

label_enum!(ReplacementState {
    Pending => "PENDING",
    Seated => "SEATED",
    Kept => "KEPT",
});

label_enum!(ReplacementCauseKind {
    Motion => "MOTION",
    OwnerDecision => "OWNER_DECISION",
});

label_enum!(ReplacementClosedByKind {
    Selection => "SELECTION",
    OwnerDecision => "OWNER_DECISION",
});

label_enum!(OrchestratorNotSelectedReason {
    NoStandingCandidate => "NO_STANDING_CANDIDATE",
    NoAcceptedCandidate => "NO_ACCEPTED_CANDIDATE",
    ExactTie => "EXACT_TIE",
    CandidatesDropped => "CANDIDATES_DROPPED",
    ReferredToOwner => "REFERRED_TO_OWNER",
});

impl OrchestratorNotSelectedReason {
    /// Whether a round closed for this reason is a failed round.
    #[must_use]
    pub const fn failed_round(self) -> bool {
        matches!(
            self,
            Self::NoStandingCandidate | Self::NoAcceptedCandidate | Self::ExactTie
        )
    }
}

label_enum!(MemberEligibility {
    Eligible => "ELIGIBLE",
    OpenRecall => "OPEN_RECALL",
    OpenRecallReview => "OPEN_RECALL_REVIEW",
    Unresponsive => "UNRESPONSIVE",
});

label_enum!(FixedRole {
    DeclinedEarlier => "DECLINED_EARLIER",
    VerifiedEarlier => "VERIFIED_EARLIER",
});

label_enum!(@projection Candidacy {
    Stood => "STOOD",
    Declined => "DECLINED",
    Invalid => "INVALID",
    NotRun => "NOT_RUN",
    Pending => "PENDING",
});

label_enum!(@projection VerifierPool {
    NotQualified => "NOT_QUALIFIED",
    Declined => "DECLINED",
    EarlierRound => "EARLIER_ROUND",
});

label_enum!(MemberResult {
    Accepted => "ACCEPTED",
    NotAccepted => "NOT_ACCEPTED",
    Dropped => "DROPPED",
});

label_enum!(OrchestratorDecisionKind {
    Review => "ORCHESTRATOR_REVIEW",
    Appointment => "ORCHESTRATOR_APPOINTMENT",
    SelectionStalled => "ORCHESTRATOR_SELECTION_STALLED",
});

label_enum!(OrchestratorDecisionCause {
    RetainedBefore => "RETAINED_BEFORE",
    TooFewLeaders => "TOO_FEW_LEADERS",
    NoDisinterestedVerifier => "NO_DISINTERESTED_VERIFIER",
    FailedRounds => "FAILED_ROUNDS",
    NoCandidate => "NO_CANDIDATE",
});

label_enum!(OrchestratorResolution {
    Keep => "KEEP",
    Replace => "REPLACE",
    Appoint => "APPOINT",
    KeepCurrent => "KEEP_CURRENT",
    Retry => "RETRY",
});

impl OrchestratorDecisionKind {
    /// The resolutions the owner may give a decision of this kind.
    #[must_use]
    pub const fn allowed(self) -> [OrchestratorResolution; 2] {
        match self {
            Self::Review => [
                OrchestratorResolution::Keep,
                OrchestratorResolution::Replace,
            ],
            Self::Appointment => [
                OrchestratorResolution::Appoint,
                OrchestratorResolution::KeepCurrent,
            ],
            Self::SelectionStalled => [
                OrchestratorResolution::Retry,
                OrchestratorResolution::KeepCurrent,
            ],
        }
    }
}

label_enum!(SeatBasis {
    Created => "CREATED",
    Selected => "SELECTED",
    OwnerAppointed => "OWNER_APPOINTED",
});

label_enum!(RetentionSource {
    SignalVote => "SIGNAL_VOTE",
    OwnerKeep => "OWNER_KEEP",
    OwnerKeepCurrent => "OWNER_KEEP_CURRENT",
});

label_enum!(@projection OrchestratorStanding {
    Seated => "SEATED",
    ReplacementPending => "REPLACEMENT_PENDING",
});

label_enum!(MistakeFact {
    Recalled => "RECALLED",
    Replaced => "REPLACED",
});

label_enum!(@projection OrchestratorSubjectKind {
    Motion => "MOTION",
    Selection => "SELECTION",
    OwnerDecision => "OWNER_DECISION",
});

/// The facts of a `POOR_DIRECT_RESULT` signal as stored: a Mission decided
/// in a Team the Orchestrator managed directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StoredPoorDirectResult {
    pub(super) team_id: Uuid,
    pub(super) leadership_revision: u64,
    pub(super) mission_id: Uuid,
    pub(super) disposition_id: Uuid,
    pub(super) plan_id: Uuid,
    pub(super) plan_revision: u64,
    pub(super) accepted_stars: u64,
    pub(super) total_stars: u64,
    pub(super) obligations: u64,
    pub(super) plan_started_at_ms: i64,
    pub(super) decided_at_ms: i64,
}

/// One verifier mistake as stored in a `VERIFIER_STANDING_LOST` signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StoredMistake {
    pub(super) selection_id: Uuid,
    pub(super) team_id: Uuid,
    pub(super) leader: Uuid,
    pub(super) selection_opened_at_ms: i64,
    pub(super) fact: String,
    pub(super) fact_id: Uuid,
    pub(super) fact_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StoredStandingLost {
    pub(super) baseline_ms: i64,
    pub(super) mistakes: Vec<StoredMistake>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoorDirectResultFacts {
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

/// A selection this Orchestrator verified whose selected leader was later
/// removed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifierMistakeView {
    pub selection_id: Uuid,
    pub team_id: Uuid,
    pub leader: MotionParticipant,
    pub selection_opened_at_ms: i64,
    pub fact: MistakeFact,
    /// The recall motion or the recall review decision.
    pub fact_id: Uuid,
    pub fact_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrchestratorSignalFacts {
    PoorDirectResult(PoorDirectResultFacts),
    VerifierStandingLost {
        baseline_ms: i64,
        /// By fact time, then selection.
        mistakes: Vec<VerifierMistakeView>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorSignalView {
    pub signal_id: Uuid,
    pub kind: OrchestratorSignalKind,
    pub grounds_key: Uuid,
    pub seat_revision: u64,
    pub orchestrator_participation_id: WorkspaceParticipationId,
    pub facts: OrchestratorSignalFacts,
    pub detected_at_ms: i64,
    pub state: OrchestratorSignalState,
    pub motion_id: Option<Uuid>,
    pub decision_id: Option<Uuid>,
    pub close_reason: Option<OrchestratorSignalCloseReason>,
    pub retry_after_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
}

/// One leader of the frozen electorate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElectorView {
    pub elector: MotionParticipant,
    pub team_id: Uuid,
    pub team_name: Option<String>,
    pub leadership_revision_at_open: u64,
    pub standing: ElectorStanding,
    /// Read now: still the ACTIVE leader of that Team at that revision.
    pub still_leader: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorProceedingsView {
    pub origin: RecallOrigin,
    pub signal: Option<OrchestratorSignalView>,
    pub owner_grounds: Option<String>,
    pub phase: RecallPhase,
    pub opinions_deadline_ms: i64,
    pub ballots_deadline_ms: i64,
    pub ballots_started_at_ms: Option<i64>,
    pub void_cause: Option<RecallVoidCause>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorMotionView {
    pub motion_id: Uuid,
    pub organization_id: OrganizationId,
    pub seat_revision: u64,
    pub subject: MotionParticipant,
    pub state: MotionState,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    /// COUNTED electors.
    pub electorate_count: u64,
    pub required_quorum: u64,
    pub minimum_yes: u64,
    pub outcome: Option<OrchestratorMotionOutcome>,
    pub void_reason: Option<OrchestratorVoidReason>,
    /// Non-null exactly when CLOSED and not VOIDED.
    pub tally: Option<MotionTally>,
    pub invalid_count: u64,
    pub electorate: Vec<ElectorView>,
    pub proceedings: OrchestratorProceedingsView,
    /// By recorded time, then participation.
    pub opinions: Vec<RecallOpinionView>,
    /// By recorded time, then participation.
    pub ballot_acts: Vec<RecallBallotActView>,
    pub exclusions: Vec<RecallExclusionView>,
    pub turns: Vec<SuccessorTurnView>,
}

/// One leader frozen at a round's open, with what the round made of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorSelectionMember {
    pub leader: MotionParticipant,
    pub team_id: Uuid,
    pub team_name: Option<String>,
    pub leadership_revision_at_open: u64,
    pub joined_at_ms: i64,
    pub accepted_count: u64,
    pub high_difficulty_accepted_count: u64,
    pub accepted_weight: u64,
    pub assigned_weight: u64,
    pub disqualified_reason: Option<DisqualifiedReason>,
    pub eligibility: MemberEligibility,
    pub fixed_role: Option<FixedRole>,
    /// `None` when no statement turn is due for this member.
    pub candidacy: Option<Candidacy>,
    pub verifier_pool: Option<VerifierPool>,
    /// Frozen when the round's verifier is chosen.
    pub may_verify: Option<bool>,
    pub result: Option<MemberResult>,
    pub rank: Option<u64>,
    pub tied: bool,
    pub selected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorSelectionView {
    pub selection_id: Uuid,
    pub organization_id: OrganizationId,
    pub replacement_id: Uuid,
    pub seat_revision: u64,
    pub round: u64,
    pub state: SelectionState,
    pub phase: SelectionPhase,
    pub verifier: Option<MotionParticipant>,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub verification_started_at_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
    pub outcome: Option<SelectionOutcome>,
    pub not_selected_reason: Option<OrchestratorNotSelectedReason>,
    pub void_reason: Option<OrchestratorVoidReason>,
    pub selected: Option<MotionParticipant>,
    pub counts_as_failed_round: Option<bool>,
    pub members: Vec<OrchestratorSelectionMember>,
    pub statements: Vec<SuccessorStatementView>,
    pub turns: Vec<SuccessorTurnView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorReviewFacts {
    pub signal: Option<OrchestratorSignalView>,
    pub owner_grounds: Option<String>,
    pub prior_motion: Option<Box<OrchestratorMotionView>>,
    pub prior_decision_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppointmentCandidate {
    pub member: OrchestratorSelectionMember,
    pub statement: SuccessorStatementView,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorAppointmentFacts {
    pub selection_id: Uuid,
    /// In rank order.
    pub candidates: Vec<AppointmentCandidate>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorStalledFacts {
    pub failed_rounds: u64,
    pub last_selection_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorDecisionView {
    pub decision_id: Uuid,
    pub kind: OrchestratorDecisionKind,
    pub cause: OrchestratorDecisionCause,
    pub state: OwnerDecisionState,
    pub seat_revision: u64,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub resolution: Option<OrchestratorResolution>,
    pub appointed: Option<MotionParticipant>,
    /// Non-null exactly when RESOLVED as KEEP or `KEEP_CURRENT`.
    pub counts_as_retention: Option<bool>,
    pub allowed_resolutions: [OrchestratorResolution; 2],
    pub review: Option<OrchestratorReviewFacts>,
    pub appointment: Option<OrchestratorAppointmentFacts>,
    pub stalled: Option<OrchestratorStalledFacts>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplacementView {
    pub replacement_id: Uuid,
    pub seat_revision: u64,
    pub state: ReplacementState,
    pub cause_kind: ReplacementCauseKind,
    pub cause_id: Uuid,
    /// Failed rounds of this replacement since it opened or since the
    /// owner's last RETRY: the count the stall rule reads.
    pub failed_rounds: u64,
    pub opened_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub closed_by: Option<(ReplacementClosedByKind, Uuid)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionView {
    pub source: RetentionSource,
    /// The vote or the decision.
    pub id: Uuid,
    pub at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorSeatView {
    pub actor: MotionParticipant,
    pub seat_revision: u64,
    pub seated_at_ms: i64,
    pub standing: OrchestratorStanding,
    pub retention: Option<RetentionView>,
    pub verifier_mistakes: u64,
    pub verifier_baseline_ms: i64,
}

/// The vote thresholds for the current leaders; the windows and the
/// successor policy are the policy crate's constants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorPolicyView {
    pub leader_count: u64,
    pub counted_leader_count: u64,
    pub vote_possible: bool,
    pub required_quorum: Option<u64>,
    pub minimum_yes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorLeaderView {
    pub team_id: Uuid,
    pub team_name: Option<String>,
    pub leader: MotionParticipant,
    pub leadership_revision: u64,
    pub standing: ElectorStanding,
    /// Never `Eligible`.
    pub candidate_block: Option<MemberEligibility>,
    pub disqualified_reason: Option<DisqualifiedReason>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndedSeatView {
    pub seat_revision: u64,
    pub actor: MotionParticipant,
    pub seated_at_ms: i64,
    pub ended_at_ms: i64,
    pub basis: SeatBasis,
    pub basis_ref: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorMotionSummary {
    pub motion_id: Uuid,
    pub seat_revision: u64,
    pub origin: RecallOrigin,
    pub outcome: OrchestratorMotionOutcome,
    pub void_reason: Option<OrchestratorVoidReason>,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorSelectionSummary {
    pub selection_id: Uuid,
    pub replacement_id: Uuid,
    pub seat_revision: u64,
    pub round: u64,
    pub outcome: SelectionOutcome,
    pub not_selected_reason: Option<OrchestratorNotSelectedReason>,
    pub void_reason: Option<OrchestratorVoidReason>,
    pub selected_participation_id: Option<WorkspaceParticipationId>,
    pub counts_as_failed_round: bool,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorDecisionSummary {
    pub decision_id: Uuid,
    pub kind: OrchestratorDecisionKind,
    pub cause: OrchestratorDecisionCause,
    pub state: OwnerDecisionState,
    pub resolution: Option<OrchestratorResolution>,
    pub counts_as_retention: Option<bool>,
    pub opened_at_ms: i64,
    pub closed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OrchestratorHistory {
    pub seats: Vec<EndedSeatView>,
    pub motions: Vec<OrchestratorMotionSummary>,
    pub selections: Vec<OrchestratorSelectionSummary>,
    pub decisions: Vec<OrchestratorDecisionSummary>,
}

/// The Organization's Orchestrator governance, from one consistent read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationOrchestratorGovernance {
    pub organization_id: OrganizationId,
    pub orchestrator: OrchestratorSeatView,
    pub policy: OrchestratorPolicyView,
    /// In Team order.
    pub leaders: Vec<OrchestratorLeaderView>,
    /// Oldest first.
    pub pending_signals: Vec<OrchestratorSignalView>,
    /// The current seat's PENDING replacement, else its latest.
    pub replacement: Option<ReplacementView>,
    pub motion: Option<OrchestratorMotionView>,
    pub selection: Option<OrchestratorSelectionView>,
    pub owner_decision: Option<OrchestratorDecisionView>,
    pub history: OrchestratorHistory,
}

/// The owner's request to open a vote on the Orchestrator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOrchestratorRecallRequest {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub expected_seat_revision: u64,
    /// 1..=1000 characters after trimming.
    pub grounds: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorOpened {
    pub kind: OrchestratorSubjectKind,
    pub id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorRecallReceipt {
    pub opened: OrchestratorOpened,
    pub governance: Box<OrganizationOrchestratorGovernance>,
    pub replayed: bool,
}

/// The owner's answer to an OPEN Orchestrator decision; `participation_id`
/// exactly for APPOINT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolveOrchestratorDecisionRequest {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub decision_id: Uuid,
    pub resolution: OrchestratorResolution,
    pub participation_id: Option<WorkspaceParticipationId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorDecisionReceipt {
    pub decision: OrchestratorDecisionView,
    pub replayed: bool,
}

/// What one Organization-level step did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OrchestratorStep {
    pub opened: Option<OrchestratorOpened>,
    /// A closed vote or round and its outcome label.
    pub decided: Option<OrchestratorDecided>,
    /// The new seat, when this step seated a successor.
    pub seated: Option<OrchestratorSeated>,
    /// Runs of DISPATCHED turns the step cancelled, for a best-effort
    /// runner cancel.
    pub cancelled_runs: Vec<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrchestratorDecided {
    Motion {
        motion_id: Uuid,
        outcome: OrchestratorMotionOutcome,
    },
    Selection {
        selection_id: Uuid,
        outcome: SelectionOutcome,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorSeated {
    pub seat_revision: u64,
    pub actor: MotionParticipant,
}

pub(super) fn optional_label<T>(
    value: Option<String>,
    decode: fn(&str) -> Result<T, OperationsError>,
) -> Result<Option<T>, OperationsError> {
    value.map(|label| decode(&label)).transpose()
}
