//! Typed commands, read models and rejections of Team recall motions and of
//! the merit-based successor selection. The election labels remain only to
//! read the legacy closed successor elections.

use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::{OperationsError, WorkspaceParticipationId};

use super::super::types::{OrganizationId, OrganizationTeamLeadership};
use super::recall::{
    RecallBallotActView, RecallExclusionView, RecallOpinionView, RecallProceedingsView,
    RecallReviewView, RecallSignalView,
};
use super::succession::{
    OrganizationOwnerDecisionView, OrganizationSuccessorSelectionSummary, SuccessorStanding,
    SuccessorTurnView, SuccessorWaiting,
};

/// Newest motion summaries returned by one Team governance read.
pub const MAX_MOTIONS_PER_READ: usize = 32;

label_enum!(
    /// `SuccessorElection` is a legacy, read-only kind.
    MotionKind {
        Recall => "RECALL",
        SuccessorElection => "SUCCESSOR_ELECTION",
    }
);

label_enum!(MotionState { Open => "OPEN", Closed => "CLOSED" });

label_enum!(
    /// `Elected`, `NotElected` and `NoQuorum` only appear on legacy
    /// elections.
    MotionOutcome {
        Recalled => "RECALLED",
        Retained => "RETAINED",
        Invalidated => "INVALIDATED",
        Elected => "ELECTED",
        NotElected => "NOT_ELECTED",
        NoQuorum => "NO_QUORUM",
        Voided => "VOIDED",
    }
);

label_enum!(
    /// `NomineeLeft` only appears on legacy elections. `NotRun` (no elector
    /// could run: participation below the quorum) is read from the recall
    /// proceedings; the motion row stores `LEADERSHIP_CHANGED` for it, the
    /// only value its deployed check leaves.
    MotionVoidReason {
        LeadershipChanged => "LEADERSHIP_CHANGED",
        NomineeLeft => "NOMINEE_LEFT",
        TeamRetired => "TEAM_RETIRED",
        NotRun => "NOT_RUN",
    }
);

label_enum!(
    /// `Nominee` only appears on legacy elections.
    MotionPosition {
        Incumbent => "INCUMBENT",
        Nominee => "NOMINEE",
        Member => "MEMBER",
    }
);

label_enum!(
    /// Frozen at open: `Tenure` and `FinalizedPerformance` are the electorate.
    MotionEligibility {
        Tenure => "TENURE",
        FinalizedPerformance => "FINALIZED_PERFORMANCE",
        Ineligible => "INELIGIBLE",
        ExcludedIncumbent => "EXCLUDED_INCUMBENT",
    }
);

label_enum!(BallotChoice {
    Yes => "YES",
    No => "NO",
    Abstain => "ABSTAIN",
});

impl MotionEligibility {
    /// Whether the roster entry is a voter of the frozen electorate.
    #[must_use]
    pub const fn votes(self) -> bool {
        matches!(self, Self::Tenure | Self::FinalizedPerformance)
    }
}

/// The owner's recall request: the Team's agents then give opinions and
/// vote; no operator command records a ballot or a result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationGovernanceCommand {
    OpenRecall {
        expected_leadership_revision: u64,
        /// Optional grounds the owner gives, 1..=1000 characters trimmed.
        grounds: Option<String>,
    },
}

/// One local-operator governance mutation of one motion of one Team.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationGovernanceRequest {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub motion_id: Uuid,
    pub command: OrganizationGovernanceCommand,
}

/// The FINAL Mission snapshot an eligibility decision used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MotionPerformanceSource {
    pub disposition_id: Uuid,
    pub accepted_weight: u64,
    pub obligation_weight: u64,
}

/// One member of the roster frozen at open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MotionRosterEntry {
    pub participation_id: WorkspaceParticipationId,
    pub profile_id: AgentProfileId,
    pub joined_at_ms: i64,
    /// Still the same JOINED membership that was frozen at open.
    pub joined: bool,
    pub position: MotionPosition,
    pub eligibility: MotionEligibility,
    pub performance: Option<MotionPerformanceSource>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MotionBallotView {
    pub voter_participation_id: WorkspaceParticipationId,
    pub voter_profile_id: AgentProfileId,
    pub sequence: u64,
    pub choice: BallotChoice,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MotionTally {
    pub yes_count: u64,
    pub no_count: u64,
    pub abstain_count: u64,
    pub absent_count: u64,
}

/// A participation with its Agent Profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MotionParticipant {
    pub participation_id: WorkspaceParticipationId,
    pub profile_id: AgentProfileId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationMotionView {
    pub motion_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub kind: MotionKind,
    pub state: MotionState,
    pub revision: u64,
    pub leadership_revision_at_open: u64,
    pub leadership_revision_after: Option<u64>,
    pub incumbent: Option<MotionParticipant>,
    pub nominee: Option<MotionParticipant>,
    pub registered_member_count: u64,
    pub incumbent_included: bool,
    pub electorate_count: u64,
    pub required_quorum: u64,
    pub minimum_yes_votes: u64,
    pub opened_at_ms: i64,
    pub deadline_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub outcome: Option<MotionOutcome>,
    pub void_reason: Option<MotionVoidReason>,
    pub lockout_until_ms: Option<i64>,
    /// `None` while OPEN and when VOIDED.
    pub tally: Option<MotionTally>,
    /// Ordered by participation identity.
    pub roster: Vec<MotionRosterEntry>,
    /// Ordered by sequence.
    pub ballots: Vec<MotionBallotView>,
    /// `None` for a legacy operator motion.
    pub proceedings: Option<RecallProceedingsView>,
    /// In recording order.
    pub opinions: Vec<RecallOpinionView>,
    /// Ordered by participation identity.
    pub ballot_acts: Vec<RecallBallotActView>,
    /// Ordered by participation identity.
    pub exclusions: Vec<RecallExclusionView>,
    /// The recall's governance turns, in creation order.
    pub turns: Vec<SuccessorTurnView>,
    /// Recorded INVALID ballot acts; part of `absent_count` at close.
    pub invalid_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationMotionSummary {
    pub motion_id: Uuid,
    pub kind: MotionKind,
    pub state: MotionState,
    pub outcome: Option<MotionOutcome>,
    pub void_reason: Option<MotionVoidReason>,
    pub opened_at_ms: i64,
    pub deadline_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub lockout_until_ms: Option<i64>,
}

/// Governance state of one Team: its current leadership, the open motion,
/// the recall lockout still in force at the read time, and the newest
/// motions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamGovernance {
    pub team_id: Uuid,
    pub leadership: OrganizationTeamLeadership,
    pub open_motion: Option<OrganizationMotionSummary>,
    pub recall_locked_until_ms: Option<i64>,
    pub motions: Vec<OrganizationMotionSummary>,
    pub open_selection: Option<OrganizationSuccessorSelectionSummary>,
    /// Newest first, at most `MAX_SELECTIONS_PER_READ`.
    pub selections: Vec<OrganizationSuccessorSelectionSummary>,
    /// The OPEN owner decision of the Team, of any kind, if any.
    pub owner_decision: Option<OrganizationOwnerDecisionView>,
    /// The cause and facts of `owner_decision` when it is a recall review.
    pub owner_review: Option<RecallReviewView>,
    /// Recall signals waiting for a step, oldest first.
    pub pending_signals: Vec<RecallSignalView>,
    pub successor_standing: SuccessorStanding,
    /// What a `WAITING_REOPEN` Team waits for; `None` for any other
    /// standing.
    pub successor_waiting: Option<SuccessorWaiting>,
}

/// Result of a governance mutation or its exact replay. The motion and the
/// Team leadership are read in the same transaction as the mutation; a
/// replay returns the current state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationGovernanceReceipt {
    pub motion: OrganizationMotionView,
    pub leadership: OrganizationTeamLeadership,
    pub replayed: bool,
}

/// Closed governance rejections; carried by `OrganizationError::Governance`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OrganizationGovernanceRejection {
    #[error("motion not found")]
    MotionNotFound,
    #[error("motion identity is already used")]
    IdentityConflict,
    #[error("stale leadership revision")]
    StaleLeadershipRevision,
    #[error("the team already has an open motion")]
    MotionAlreadyOpen,
    #[error("recall needs an active team leader")]
    RecallNotApplicable,
    #[error("recall is locked out after a missed quorum")]
    RecallLockedOut,
    #[error("the frozen electorate has fewer than two voters")]
    ElectorateInsufficient,
    #[error("a recall review awaits the owner")]
    RecallReviewOpen,
    #[error("successor selection not found")]
    SelectionNotFound,
    #[error("owner decision not found")]
    OwnerDecisionNotFound,
    #[error("owner decision is not open")]
    OwnerDecisionNotOpen,
    #[error("this owner decision kind is not resolved by the owner")]
    OwnerDecisionNotResolvable,
    #[error("stale orchestrator seat revision")]
    StaleSeatRevision,
    #[error("the organization has no active team leader")]
    NoTeamLeader,
    #[error("a replacement of the orchestrator is pending")]
    ReplacementPending,
    #[error("an orchestrator vote, selection or decision is open")]
    OrchestratorGovernanceOpen,
    #[error("the participation is not a listed candidate")]
    NotAListedCandidate,
    #[error("the candidate is no longer a valid option")]
    StaleOption,
}
