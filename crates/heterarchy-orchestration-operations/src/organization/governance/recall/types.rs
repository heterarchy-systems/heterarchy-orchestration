//! Labels, read models and driver-facing values of the agent-performed
//! recall.

use serde::Deserialize;
use uuid::Uuid;

use crate::{OperationsError, WorkspaceParticipationId};

use super::super::succession::SuccessorPlan;
use super::super::types::{MotionOutcome, MotionParticipant, MotionVoidReason};

label_enum!(RecallOrigin {
    Signal => "SIGNAL",
    OwnerRequest => "OWNER_REQUEST",
});

label_enum!(RecallPhase {
    Opinions => "OPINIONS",
    Ballots => "BALLOTS",
});

label_enum!(
    /// `NotRun`: participation stayed below the frozen quorum because
    /// electors' turns never started; infrastructure never decides a recall.
    RecallVoidCause { NotRun => "NOT_RUN" }
);

label_enum!(RecallActKind {
    Yes => "YES",
    No => "NO",
    Abstain => "ABSTAIN",
    Invalid => "INVALID",
});

label_enum!(
    /// Why a counted elector's ballot is INVALID: the last started reply
    /// was malformed, no reply came, or the actor was skipped (profile
    /// retired, provider disabled, ...), which is no strike.
    RecallInvalidCode {
        MalformedReply => "MALFORMED_REPLY",
        NoReply => "NO_REPLY",
        ActorSkipped => "ACTOR_SKIPPED",
    }
);

impl RecallInvalidCode {
    /// Whether the code counts towards the unresponsive rule.
    #[must_use]
    pub const fn strikes(self) -> bool {
        !matches!(self, Self::ActorSkipped)
    }
}

label_enum!(RecallExclusionReason {
    Unresponsive => "UNRESPONSIVE",
});

label_enum!(RecallSignalKind {
    PoorMissionResult => "POOR_MISSION_RESULT",
});

label_enum!(
    /// `Opened` and `Escalated` stay so once their recall or review ends,
    /// with `closed_at_ms` and a close reason.
    RecallSignalState {
        Pending => "PENDING",
        Opened => "OPENED",
        Escalated => "ESCALATED",
        Covered => "COVERED",
        Dismissed => "DISMISSED",
    }
);

label_enum!(RecallSignalCloseReason {
    Recalled => "RECALLED",
    Retained => "RETAINED",
    Kept => "KEPT",
    Replaced => "REPLACED",
    CoveredByOpenRecall => "COVERED_BY_OPEN_RECALL",
    CoveredByRetention => "COVERED_BY_RETENTION",
    LeadershipChanged => "LEADERSHIP_CHANGED",
    TeamRetired => "TEAM_RETIRED",
    OrganizationArchived => "ORGANIZATION_ARCHIVED",
});

label_enum!(RecallReviewCause {
    RetainedBefore => "RETAINED_BEFORE",
    TeamTooSmall => "TEAM_TOO_SMALL",
});

/// The facts of a `POOR_MISSION_RESULT` signal, as the scan recorded them:
/// the decided Mission, its plan revision and its difficulty stars.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PoorMissionResultFacts {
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

/// One recall signal with its facts as recorded (canonical JSON).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallSignalView {
    pub signal_id: Uuid,
    pub kind: RecallSignalKind,
    /// The Mission whose result is the grounds.
    pub grounds_key: Uuid,
    pub leader_participation_id: WorkspaceParticipationId,
    pub leadership_revision: u64,
    pub facts_json: String,
    pub detected_at_ms: i64,
    pub state: RecallSignalState,
    /// The latest recall it opened.
    pub motion_id: Option<Uuid>,
    pub decision_id: Option<Uuid>,
    pub close_reason: Option<RecallSignalCloseReason>,
    pub retry_after_ms: Option<i64>,
    pub closed_at_ms: Option<i64>,
}

impl RecallSignalView {
    /// The recorded facts as their closed type.
    ///
    /// # Errors
    /// `Corrupt` when the stored text is not exactly that type.
    pub fn facts(&self) -> Result<PoorMissionResultFacts, OperationsError> {
        match self.kind {
            RecallSignalKind::PoorMissionResult => serde_json::from_str(&self.facts_json)
                .map_err(|_| OperationsError::Corrupt("organization recall signal facts")),
        }
    }
}

/// How an agent-driven recall runs: its origin and grounds, phase and real
/// deadlines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallProceedingsView {
    pub origin: RecallOrigin,
    /// The signal of a SIGNAL recall, with its facts.
    pub signal: Option<RecallSignalView>,
    pub owner_grounds: Option<String>,
    pub phase: RecallPhase,
    pub opinions_deadline_ms: i64,
    pub ballots_deadline_ms: i64,
    pub ballots_started_at_ms: Option<i64>,
    pub void_cause: Option<RecallVoidCause>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallOpinionView {
    pub author: MotionParticipant,
    pub turn_id: Uuid,
    pub opinion: String,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallBallotActView {
    pub voter: MotionParticipant,
    /// `None` for a system-recorded INVALID act.
    pub turn_id: Option<Uuid>,
    pub kind: RecallActKind,
    pub reason: Option<String>,
    pub invalid_code: Option<RecallInvalidCode>,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecallExclusionView {
    pub member: MotionParticipant,
    pub reason: RecallExclusionReason,
}

/// The cause and facts of a `RECALL_REVIEW` owner decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallReviewView {
    pub decision_id: Uuid,
    pub cause: RecallReviewCause,
    pub leader_participation_id: WorkspaceParticipationId,
    pub leadership_revision: u64,
    pub signal: RecallSignalView,
    /// The earlier retention of a `RETAINED_BEFORE` review: a SIGNAL recall
    /// closed RETAINED, or an owner's KEEP.
    pub prior_motion_id: Option<Uuid>,
    pub prior_decision_id: Option<Uuid>,
}

/// What one signal step did for one Team.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecallSignalStep {
    /// Nothing opened (no signal due, or the Team is busy).
    Idle,
    Opened {
        motion_id: Uuid,
    },
    Escalated {
        decision_id: Uuid,
    },
    /// The electorate reaches two voters by tenure at this time.
    Waiting {
        retry_after_ms: i64,
    },
}

/// The turns a recall's phase needs now and the runs its phase change
/// cancelled; the same shape as the successor plan.
pub type RecallPlan = SuccessorPlan;

/// A closed recall.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecallDecision {
    pub motion_id: Uuid,
    pub outcome: MotionOutcome,
    /// `NotRun` for a recall no elector could run.
    pub void_reason: Option<MotionVoidReason>,
    /// Runs of the DISPATCHED turns the close cancelled, for a best-effort
    /// runner cancel.
    pub cancelled_runs: Vec<Uuid>,
}

/// A leader released because the Team fell below the leader line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderRelease {
    pub released: WorkspaceParticipationId,
    /// Runs of the DISPATCHED turns of the recall it voided.
    pub cancelled_runs: Vec<Uuid>,
}
