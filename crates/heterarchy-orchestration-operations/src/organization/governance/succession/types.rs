//! Labels, read models and the driver-facing values of the successor
//! selection.

use heterarchy_orchestration_policy::organization_governance::recall::{
    BALLOT_TURN_TIMEOUT_MS, OPINION_TURN_TIMEOUT_MS,
};
use heterarchy_orchestration_policy::organization_governance::succession::{
    CriterionJudgment, StatementDefect, SuccessorCriterion, SuccessorDisqualification,
    TURN_TIMEOUT_MS,
};
use uuid::Uuid;

use crate::{OperationsError, WorkspaceParticipationId};

use super::super::super::types::OrganizationId;
use super::super::types::MotionParticipant;

/// Selection summaries returned by one Team governance read, newest first.
pub const MAX_SELECTIONS_PER_READ: usize = 32;

label_enum!(SelectionState {
    Open => "OPEN",
    Closed => "CLOSED",
});

label_enum!(SelectionPhase {
    Statements => "STATEMENTS",
    Verification => "VERIFICATION",
});

label_enum!(SelectionOutcome {
    Selected => "SELECTED",
    NotSelected => "NOT_SELECTED",
    Voided => "VOIDED",
});

label_enum!(SelectionNotSelectedReason {
    NoAcceptedCandidate => "NO_ACCEPTED_CANDIDATE",
    ExactTie => "EXACT_TIE",
});

label_enum!(SelectionVoidReason {
    LeadershipChanged => "LEADERSHIP_CHANGED",
    TeamRetired => "TEAM_RETIRED",
    TeamTooSmall => "TEAM_TOO_SMALL",
});

label_enum!(DisqualifiedReason {
    ExcludedIncumbent => "EXCLUDED_INCUMBENT",
    NotEvaluable => "NOT_EVALUABLE",
    BelowMinimumWork => "BELOW_MINIMUM_WORK",
    NoHighDifficultyWork => "NO_HIGH_DIFFICULTY_WORK",
    BelowMinimumRate => "BELOW_MINIMUM_RATE",
});

impl DisqualifiedReason {
    pub(super) const fn from_policy(reason: SuccessorDisqualification) -> Self {
        match reason {
            SuccessorDisqualification::ExcludedIncumbent => Self::ExcludedIncumbent,
            SuccessorDisqualification::NotEvaluable => Self::NotEvaluable,
            SuccessorDisqualification::BelowMinimumWork => Self::BelowMinimumWork,
            SuccessorDisqualification::NoHighDifficultyWork => Self::NoHighDifficultyWork,
            SuccessorDisqualification::BelowMinimumRate => Self::BelowMinimumRate,
        }
    }
}

label_enum!(MemberStanding {
    NotJoined => "NOT_JOINED",
    NotQualified => "NOT_QUALIFIED",
    Declined => "DECLINED",
    Invalid => "INVALID",
    NoStatement => "NO_STATEMENT",
    NotAccepted => "NOT_ACCEPTED",
    Accepted => "ACCEPTED",
});

label_enum!(StatementState {
    Declined => "DECLINED",
    Invalid => "INVALID",
    Valid => "VALID",
});

label_enum!(
    /// `MALFORMED_REPLY`: the turn's reply was malformed; its turn is
    /// MALFORMED with the parser's defect as failure code.
    StatementInvalidReason {
    MissingSection => "MISSING_SECTION",
    SectionOutOfBounds => "SECTION_OUT_OF_BOUNDS",
    BadCitation => "BAD_CITATION",
    DeclineReasonMissing => "DECLINE_REASON_MISSING",
    MalformedReply => "MALFORMED_REPLY",
});

impl StatementInvalidReason {
    pub(super) const fn from_policy(defect: StatementDefect) -> Self {
        match defect {
            StatementDefect::MissingSection => Self::MissingSection,
            StatementDefect::SectionOutOfBounds => Self::SectionOutOfBounds,
            StatementDefect::BadCitation => Self::BadCitation,
            StatementDefect::DeclineReasonMissing => Self::DeclineReasonMissing,
        }
    }
}

label_enum!(Criterion {
    Goal => "GOAL",
    Plan => "PLAN",
    Risks => "RISKS",
    Handover => "HANDOVER",
});

impl Criterion {
    pub(super) const fn from_policy(criterion: SuccessorCriterion) -> Self {
        match criterion {
            SuccessorCriterion::Goal => Self::Goal,
            SuccessorCriterion::Plan => Self::Plan,
            SuccessorCriterion::Risks => Self::Risks,
            SuccessorCriterion::Handover => Self::Handover,
        }
    }
    pub(in crate::organization::governance) const fn policy(self) -> SuccessorCriterion {
        match self {
            Self::Goal => SuccessorCriterion::Goal,
            Self::Plan => SuccessorCriterion::Plan,
            Self::Risks => SuccessorCriterion::Risks,
            Self::Handover => SuccessorCriterion::Handover,
        }
    }
}

label_enum!(Judgment {
    Met => "MET",
    Unmet => "UNMET",
    Unobserved => "UNOBSERVED",
});

impl Judgment {
    pub(super) const fn from_policy(judgment: CriterionJudgment) -> Self {
        match judgment {
            CriterionJudgment::Met => Self::Met,
            CriterionJudgment::Unmet => Self::Unmet,
            CriterionJudgment::Unobserved => Self::Unobserved,
        }
    }

    pub(in crate::organization::governance) const fn policy(self) -> CriterionJudgment {
        match self {
            Self::Met => CriterionJudgment::Met,
            Self::Unmet => CriterionJudgment::Unmet,
            Self::Unobserved => CriterionJudgment::Unobserved,
        }
    }
}

label_enum!(
    /// What a governance turn acts on: the successor kinds a selection,
    /// the recall kinds a motion, the Orchestrator kinds the Orchestrator's
    /// vote or selection round.
    TurnSubjectKind {
        SuccessorStatement => "SUCCESSOR_STATEMENT",
        SuccessorVerdict => "SUCCESSOR_VERDICT",
        RecallOpinion => "RECALL_OPINION",
        RecallBallot => "RECALL_BALLOT",
        OrchestratorOpinion => "ORCHESTRATOR_OPINION",
        OrchestratorBallot => "ORCHESTRATOR_BALLOT",
        OrchestratorStatement => "ORCHESTRATOR_STATEMENT",
        OrchestratorVerdict => "ORCHESTRATOR_VERDICT",
    }
);

impl TurnSubjectKind {
    /// The runner timeout of one turn of this kind.
    #[must_use]
    pub const fn timeout_ms(self) -> u64 {
        match self {
            Self::SuccessorStatement
            | Self::SuccessorVerdict
            | Self::OrchestratorStatement
            | Self::OrchestratorVerdict => TURN_TIMEOUT_MS,
            Self::RecallOpinion | Self::OrchestratorOpinion => OPINION_TURN_TIMEOUT_MS,
            Self::RecallBallot | Self::OrchestratorBallot => BALLOT_TURN_TIMEOUT_MS,
        }
    }
}

/// The governance subject a turn belongs to: a successor selection, a
/// recall motion, the Orchestrator's vote or one of its selection rounds.
/// Claim, skip, release, failure, expiry and the sweeps are shared; the
/// phase a turn needs is read from its scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnScope {
    Selection(Uuid),
    Motion(Uuid),
    OrchestratorMotion(Uuid),
    OrchestratorSelection(Uuid),
}

impl TurnScope {
    #[must_use]
    pub const fn id(self) -> Uuid {
        match self {
            Self::Selection(id)
            | Self::Motion(id)
            | Self::OrchestratorMotion(id)
            | Self::OrchestratorSelection(id) => id,
        }
    }
}

label_enum!(TurnState {
    Pending => "PENDING",
    Dispatched => "DISPATCHED",
    Completed => "COMPLETED",
    Malformed => "MALFORMED",
    Failed => "FAILED",
    Skipped => "SKIPPED",
    Lost => "LOST",
    Cancelled => "CANCELLED",
});

label_enum!(
    /// `RecallReview` asks the owner to keep or replace an ACTIVE leader a
    /// recall signal could not be decided for by a vote.
    OwnerDecisionKind {
        SuccessorSelectionStalled => "SUCCESSOR_SELECTION_STALLED",
        VerifierUnavailable => "VERIFIER_UNAVAILABLE",
        RecallReview => "RECALL_REVIEW",
    }
);

impl OwnerDecisionKind {
    /// The kinds the successor selection opens and supersedes.
    pub(in crate::organization::governance) const SUCCESSOR: [Self; 2] =
        [Self::SuccessorSelectionStalled, Self::VerifierUnavailable];

    /// The resolutions the owner may give a decision of this kind.
    #[must_use]
    pub const fn allowed(self) -> [OwnerResolution; 2] {
        match self {
            Self::SuccessorSelectionStalled => {
                [OwnerResolution::Retry, OwnerResolution::KeepOrchestrator]
            }
            Self::VerifierUnavailable => [
                OwnerResolution::ReinstateVerifier,
                OwnerResolution::KeepOrchestrator,
            ],
            Self::RecallReview => [OwnerResolution::Keep, OwnerResolution::Replace],
        }
    }
}

label_enum!(OwnerDecisionState {
    Open => "OPEN",
    Resolved => "RESOLVED",
    Superseded => "SUPERSEDED",
});

label_enum!(
    /// `SUCCESSOR_SELECTION_STALLED` takes `RETRY` or `KEEP_ORCHESTRATOR`;
    /// `VERIFIER_UNAVAILABLE` takes `REINSTATE_VERIFIER` or
    /// `KEEP_ORCHESTRATOR`; `RECALL_REVIEW` takes `KEEP` (the leader stays)
    /// or `REPLACE` (the leader is recalled).
    OwnerResolution {
    Retry => "RETRY",
    KeepOrchestrator => "KEEP_ORCHESTRATOR",
    ReinstateVerifier => "REINSTATE_VERIFIER",
    Keep => "KEEP",
    Replace => "REPLACE",
});

impl OwnerResolution {
    /// Whether the owner may answer a decision of `kind` with this.
    #[must_use]
    pub(super) fn answers(self, kind: OwnerDecisionKind) -> bool {
        kind.allowed().contains(&self)
    }
}

label_enum!(@projection
    /// Where a Team stands on the way to a successor. `SelectionDue`: a
    /// selection would open on the next driver step. `OwnerDecisionDue`:
    /// no verifier is available and the owner decision that asks about it
    /// opens on the next driver step. `OwnerDecisionOpen`: the Team's OPEN
    /// owner decision is the one the owner answers.
    SuccessorStanding {
        NotApplicable => "NOT_APPLICABLE",
        NoQualifiedMember => "NO_QUALIFIED_MEMBER",
        TeamTooSmall => "TEAM_TOO_SMALL",
        SelectionDue => "SELECTION_DUE",
        SelectionOpen => "SELECTION_OPEN",
        WaitingReopen => "WAITING_REOPEN",
        OwnerDecisionDue => "OWNER_DECISION_DUE",
        OwnerDecisionOpen => "OWNER_DECISION_OPEN",
    }
);

label_enum!(@projection
    /// Why a Team waits to reopen. `ReopenTimer`: the last round closed
    /// `NOT_SELECTED`; changed inputs or the reopen time reopen it.
    /// `OrchestratorKept`: the owner kept the Orchestrator at this
    /// leadership revision; only changed inputs (after a stall) or an
    /// available verifier (after a missing one) reopen it, with no timer.
    SuccessorWaitingReason {
        ReopenTimer => "REOPEN_TIMER",
        OrchestratorKept => "ORCHESTRATOR_KEPT",
    }
);

/// What a `WAITING_REOPEN` Team waits for; `reopen_at_ms` is `None` when
/// no timer applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuccessorWaiting {
    pub reason: SuccessorWaitingReason,
    pub reopen_at_ms: Option<i64>,
}

/// What one driver step did for one Team.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SuccessorStep {
    Opened {
        selection_id: Uuid,
    },
    /// Nothing was opened; the standing says why.
    Idle(SuccessorStanding),
}

/// A turn the driver must run, read back after planning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingTurn {
    pub turn_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub scope: TurnScope,
    pub subject_kind: TurnSubjectKind,
    /// The selection (or round) for a statement turn; the statement's turn
    /// id for a verifier turn; the motion (or vote) for an opinion or
    /// ballot turn.
    pub subject_id: Uuid,
    pub actor: MotionParticipant,
    pub attempt: u64,
}

/// The runner facts recorded when a PENDING turn is dispatched. The turn
/// token is not among them: the store generates it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TurnDispatch {
    pub profile_revision: u64,
    pub engine: String,
    pub model: Option<String>,
    pub run_id: Uuid,
    pub prompt_digest: [u8; 32],
}

/// The VALID statement a verifier turn judges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatementUnderReview {
    pub candidate: MotionParticipant,
    pub sections: SuccessorStatementSectionsView,
}

/// A DISPATCHED turn, as only `claim_governance_turn` hands it out: the
/// prompt inputs and the token the runner must echo. Recording a result or
/// a failure consumes it.
#[derive(Debug, PartialEq, Eq)]
pub struct DispatchedTurn {
    pub(super) turn_id: Uuid,
    pub(super) organization_id: OrganizationId,
    pub(super) team_id: Uuid,
    pub(super) scope: TurnScope,
    pub(super) subject_kind: TurnSubjectKind,
    pub(super) subject_id: Uuid,
    pub(super) actor: MotionParticipant,
    pub(super) attempt: u64,
    pub(super) run_id: Uuid,
    pub(super) token: String,
    pub(super) statement: Option<StatementUnderReview>,
}

impl DispatchedTurn {
    #[must_use]
    pub const fn turn_id(&self) -> Uuid {
        self.turn_id
    }

    #[must_use]
    pub const fn organization_id(&self) -> OrganizationId {
        self.organization_id
    }

    #[must_use]
    pub const fn team_id(&self) -> Uuid {
        self.team_id
    }

    #[must_use]
    pub const fn scope(&self) -> TurnScope {
        self.scope
    }

    #[must_use]
    pub const fn subject_kind(&self) -> TurnSubjectKind {
        self.subject_kind
    }

    /// The selection for a statement turn; the statement's turn for a
    /// verifier turn; the motion for a recall turn.
    #[must_use]
    pub const fn subject_id(&self) -> Uuid {
        self.subject_id
    }

    #[must_use]
    pub const fn actor(&self) -> MotionParticipant {
        self.actor
    }

    #[must_use]
    pub const fn attempt(&self) -> u64 {
        self.attempt
    }

    #[must_use]
    pub const fn run_id(&self) -> Uuid {
        self.run_id
    }

    /// The fresh token the reply must carry; 32 lowercase hex characters.
    #[must_use]
    pub fn token(&self) -> &str {
        &self.token
    }

    /// The statement a verifier turn judges; `None` for a statement turn.
    #[must_use]
    pub const fn statement(&self) -> Option<&StatementUnderReview> {
        self.statement.as_ref()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ClaimOutcome {
    /// Dispatched now, or already dispatched to the same run.
    Claimed(Box<DispatchedTurn>),
    /// `MAX_TURNS_IN_FLIGHT` turns are dispatched; try later.
    Busy,
    /// The turn is no longer PENDING or its phase has passed; it was
    /// cancelled when still PENDING.
    Gone,
    /// The turn was released less than `TURN_RELEASE_BACKOFF_MS` ago.
    Deferred,
}

/// What planning the OPEN selection's phase did.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SuccessorPlan {
    /// PENDING turns ready to claim (a turn released within the backoff
    /// is left out).
    pub pending: Vec<PendingTurn>,
    /// Runs of DISPATCHED turns the end of the statements phase cancelled.
    pub cancelled_runs: Vec<Uuid>,
}

/// A decided selection and the runs of the DISPATCHED turns it cancelled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionDecision {
    pub outcome: SelectionOutcome,
    pub cancelled_runs: Vec<Uuid>,
}

/// A dispatched turn that produced no reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TurnFailure {
    /// The runner call failed or timed out.
    Failed { code: String },
    /// Nothing may be launched for a turn that is already dispatched: a
    /// skip is recorded on the PENDING turn through
    /// `skip_governance_turn`, and reporting one here is invalid input.
    Skipped { code: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnRecorded {
    Recorded,
    /// The turn was no longer DISPATCHED or its phase had passed; the
    /// result was dropped and a DISPATCHED turn cancelled.
    Dropped,
}

/// Request to resolve an OPEN owner decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolveOwnerDecisionRequest {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub decision_id: Uuid,
    pub resolution: OwnerResolution,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationOwnerDecisionView {
    pub decision_id: Uuid,
    pub kind: OwnerDecisionKind,
    pub state: OwnerDecisionState,
    pub leadership_revision_at_open: u64,
    pub opening_selection_id: Option<Uuid>,
    pub opened_at_ms: i64,
    pub resolution: Option<OwnerResolution>,
    pub closed_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OwnerDecisionReceipt {
    pub decision: OrganizationOwnerDecisionView,
    pub replayed: bool,
}

/// One member's frozen qualification and, once decided, final standing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SuccessorSelectionMember {
    pub member: MotionParticipant,
    pub joined_at_ms: i64,
    pub accepted_count: u64,
    pub high_difficulty_accepted_count: u64,
    pub accepted_weight: u64,
    pub assigned_weight: u64,
    pub disqualified_reason: Option<DisqualifiedReason>,
    pub standing: Option<MemberStanding>,
    pub tied: bool,
    pub selected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuccessorStatementSectionsView {
    pub goal: String,
    pub plan: String,
    pub risks: String,
    pub handover: String,
    pub citations: Vec<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuccessorJudgmentView {
    pub criterion: Criterion,
    pub judgment: Judgment,
    pub evidence: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuccessorStatementView {
    pub turn_id: Uuid,
    pub candidate: MotionParticipant,
    pub state: StatementState,
    pub invalid_reason: Option<StatementInvalidReason>,
    pub decline_reason: Option<String>,
    pub sections: Option<SuccessorStatementSectionsView>,
    pub recorded_at_ms: i64,
    /// Empty until the verifier's act; then one per criterion.
    pub judgments: Vec<SuccessorJudgmentView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuccessorTurnView {
    pub turn_id: Uuid,
    pub subject_kind: TurnSubjectKind,
    pub subject_id: Uuid,
    pub actor: MotionParticipant,
    pub attempt: u64,
    pub state: TurnState,
    pub engine: Option<String>,
    pub model: Option<String>,
    pub run_id: Option<Uuid>,
    pub failure_code: Option<String>,
    pub created_at_ms: i64,
    pub finished_at_ms: Option<i64>,
    /// Times the turn went back to PENDING because its run never started.
    pub release_count: u64,
    pub last_release_code: Option<String>,
    pub last_released_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationSuccessorSelectionView {
    pub selection_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub round: u64,
    pub state: SelectionState,
    pub phase: SelectionPhase,
    pub leadership_revision_at_open: u64,
    pub leadership_revision_after: Option<u64>,
    pub excluded: Option<MotionParticipant>,
    pub verifier: MotionParticipant,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub verification_started_at_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
    pub outcome: Option<SelectionOutcome>,
    pub not_selected_reason: Option<SelectionNotSelectedReason>,
    pub void_reason: Option<SelectionVoidReason>,
    pub selected: Option<MotionParticipant>,
    pub members: Vec<SuccessorSelectionMember>,
    pub statements: Vec<SuccessorStatementView>,
    pub turns: Vec<SuccessorTurnView>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationSuccessorSelectionSummary {
    pub selection_id: Uuid,
    pub round: u64,
    pub state: SelectionState,
    pub phase: SelectionPhase,
    pub outcome: Option<SelectionOutcome>,
    pub not_selected_reason: Option<SelectionNotSelectedReason>,
    pub void_reason: Option<SelectionVoidReason>,
    pub selected_participation_id: Option<WorkspaceParticipationId>,
    pub opened_at_ms: i64,
    pub statements_deadline_ms: i64,
    pub verification_deadline_ms: i64,
    pub closed_at_ms: Option<i64>,
}

pub(super) fn stored_label<T>(
    value: Option<String>,
    decode: fn(&str) -> Result<T, OperationsError>,
) -> Result<Option<T>, OperationsError> {
    value.map(|label| decode(&label)).transpose()
}
