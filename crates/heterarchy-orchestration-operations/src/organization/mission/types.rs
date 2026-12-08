//! Typed commands, read models and rejections of Organization Missions.

use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::{OperationsError, WorkspaceParticipationId};

use super::super::types::{OrganizationId, OrganizationTeamLeadership};

/// Maximum bytes of a Mission purpose, summary, rationale or replan reason.
/// Together with the other bounds this keeps the worst-case Mission body
/// under the gateway's 1 MiB response cap.
pub const MAX_MISSION_TEXT_BYTES: usize = 1_024;
/// Maximum bytes of one obligation's acceptance criteria.
pub const MAX_ACCEPTANCE_CRITERIA_BYTES: usize = 2_048;
/// Engineering bound on one obligation weight; not a weight scale.
pub const MAX_OBLIGATION_WEIGHT: u64 = 1_000_000;
/// Obligations of one plan version.
pub const MAX_PLAN_OBLIGATIONS: usize = 32;
/// Leader candidates of one plan version.
pub const MAX_PLAN_CANDIDATES: usize = 8;
/// Submissions of one obligation.
pub const MAX_SUBMISSIONS_PER_OBLIGATION: usize = 4;
/// Verdicts of one obligation.
pub const MAX_VERDICTS_PER_OBLIGATION: usize = 4;
/// Recorded responses of one candidate.
pub const MAX_RESPONSES_PER_CANDIDATE: usize = 16;
/// Evidence rows of one candidate per kind.
pub const MAX_EVIDENCE_PER_CANDIDATE_KIND: usize = 4;
/// Dispositions of one plan; the last slot is reserved for a terminal
/// (`DECIDED` or `REPLAN`) disposition.
pub const MAX_DISPOSITIONS_PER_PLAN: usize = 32;
/// Furthest decision checkpoint T2 after the server clock at publish: 366
/// days. A T2 in the wrong unit would otherwise hold the Team until it retires.
pub const MAX_PLAN_HORIZON_MS: i64 = 366 * 24 * 60 * 60 * 1_000;
/// Newest Missions returned by one Team Mission list read.
pub const MAX_MISSIONS_PER_READ: usize = 32;

/// Closed text enums stored as UPPERCASE labels.
macro_rules! label_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        label_enum!(@projection $(#[$meta])* $name { $($variant => $label),+ });

        impl $name {
            pub(in crate::organization) fn decode(value: &str) -> Result<Self, OperationsError> {
                Self::parse(value).ok_or(OperationsError::Corrupt(stringify!($name)))
            }
        }
    };
    (@projection $(#[$meta:meta])* $name:ident { $($variant:ident => $label:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name {
            $($variant),+
        }

        impl $name {
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $label),+
                }
            }

            /// Parse an UPPERCASE wire or storage label.
            #[must_use]
            pub fn parse(value: &str) -> Option<Self> {
                match value {
                    $($label => Some(Self::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

label_enum!(MissionState { Open => "OPEN", Closed => "CLOSED" });

label_enum!(MissionCloseReason {
    AbandonedBeforeStart => "ABANDONED_BEFORE_START",
    TeamRetired => "TEAM_RETIRED",
    PlanDecided => "PLAN_DECIDED",
    PlanReplanned => "PLAN_REPLANNED",
});

label_enum!(MissionPlanState {
    Draft => "DRAFT",
    Started => "STARTED",
    Decided => "DECIDED",
    Replanned => "REPLANNED",
});

label_enum!(
    @projection
    /// Current status of one obligation from its latest verdict; `Pending`
    /// is the absence of a verdict, never a failure by time. Derived, never
    /// stored.
    ObligationStatus {
        Pending => "PENDING",
        Accepted => "ACCEPTED",
        ConfirmedUnfulfilled => "CONFIRMED_UNFULFILLED",
    }
);

label_enum!(MissionVerdict {
    Accepted => "ACCEPTED",
    ConfirmedUnfulfilled => "CONFIRMED_UNFULFILLED",
});

label_enum!(MissionCandidateResponse {
    Accepted => "ACCEPTED",
    Declined => "DECLINED",
    Unavailable => "UNAVAILABLE",
});

label_enum!(
    /// The response the merit comparison uses: `Unavailable` whenever the
    /// candidate is no longer a JOINED member, else the latest recorded one.
    EffectiveCandidateResponse {
        Accepted => "ACCEPTED",
        Declined => "DECLINED",
        Unavailable => "UNAVAILABLE",
        NoResponse => "NO_RESPONSE",
    }
);

label_enum!(MissionEvidenceKind {
    SubstantiveWork => "SUBSTANTIVE_WORK",
    Qualification => "QUALIFICATION",
});

label_enum!(MissionPerformanceState {
    NotEvaluable => "NOT_EVALUABLE",
    Pending => "PENDING",
    Final => "FINAL",
});

label_enum!(MissionDispositionKind {
    PendingReview => "PENDING_REVIEW",
    Hold => "HOLD",
    Decided => "DECIDED",
    Replan => "REPLAN",
});

label_enum!(MissionMeritOutcome {
    Selected => "SELECTED",
    Leaderless => "LEADERLESS",
    Hold => "HOLD",
});

label_enum!(MissionHoldReason {
    RevalidationRequired => "REVALIDATION_REQUIRED",
    MissingSubstantiveWorkEvidence => "MISSING_SUBSTANTIVE_WORK_EVIDENCE",
    MissingQualificationEvidence => "MISSING_QUALIFICATION_EVIDENCE",
    MissingPerformanceEvaluation => "MISSING_PERFORMANCE_EVALUATION",
    PerformanceNotFinal => "PERFORMANCE_NOT_FINAL",
    TopCandidateUnavailable => "TOP_CANDIDATE_UNAVAILABLE",
    TopCandidateNoResponse => "TOP_CANDIDATE_NO_RESPONSE",
});

label_enum!(MissionLeaderlessReason {
    NoEligibleCandidate => "NO_ELIGIBLE_CANDIDATE",
    ExactTie => "EXACT_TIE",
});

/// One pre-declared personal obligation of a plan version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionObligationInput {
    pub obligation_id: Uuid,
    pub assignee_participation_id: WorkspaceParticipationId,
    pub weight: u64,
    pub acceptance_criteria: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishMissionPlan {
    pub plan_id: Uuid,
    pub expected_plan_revision: u64,
    pub t1_submission_cutoff_ms: i64,
    pub t2_checkpoint_ms: i64,
    pub candidate_participation_ids: Vec<WorkspaceParticipationId>,
    pub obligations: Vec<MissionObligationInput>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMissionSubmission {
    pub submission_id: Uuid,
    pub obligation_id: Uuid,
    pub summary: String,
    pub dag_run_id: Option<Uuid>,
}

/// A verdict and what it cites: `Accepted` always names a submission,
/// `ConfirmedUnfulfilled` never does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissionVerdictInput {
    Accepted { submission_id: Uuid },
    ConfirmedUnfulfilled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMissionVerdict {
    pub verdict_id: Uuid,
    pub obligation_id: Uuid,
    pub expected_verdict_sequence: u64,
    pub verdict: MissionVerdictInput,
    pub verifier_participation_id: WorkspaceParticipationId,
    pub rationale: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMissionCandidateEvidence {
    pub participation_id: WorkspaceParticipationId,
    pub evidence_id: Uuid,
    pub kind: MissionEvidenceKind,
    pub summary: String,
    pub submission_id: Option<Uuid>,
    pub dag_run_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluateMissionDisposition {
    pub disposition_id: Uuid,
    pub expected_fact_revision: u64,
    pub expected_leadership_revision: u64,
    /// `None` is no revalidation; `Some([])` is an explicit empty set.
    pub revalidated_eligible_candidate_ids: Option<Vec<WorkspaceParticipationId>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplanMission {
    pub disposition_id: Uuid,
    pub expected_fact_revision: u64,
    pub reason: String,
}

/// The ten Mission mutations of this slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationMissionCommand {
    Create {
        purpose: String,
    },
    Close,
    PublishPlan(PublishMissionPlan),
    StartPlan {
        expected_plan_revision: u64,
    },
    RecordSubmission(RecordMissionSubmission),
    RecordVerdict(RecordMissionVerdict),
    RecordCandidateResponse {
        participation_id: WorkspaceParticipationId,
        response: MissionCandidateResponse,
    },
    RecordCandidateEvidence(RecordMissionCandidateEvidence),
    EvaluateDisposition(EvaluateMissionDisposition),
    Replan(ReplanMission),
}

/// One local-operator Mission mutation of one Organization Team.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationMissionRequest {
    pub request_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub mission_id: Uuid,
    pub command: OrganizationMissionCommand,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionSubmissionView {
    pub submission_id: Uuid,
    pub summary: String,
    pub dag_run_id: Option<Uuid>,
    pub submitted_at_ms: i64,
    pub late: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionVerdictView {
    pub verdict_id: Uuid,
    pub sequence: u64,
    pub verdict: MissionVerdict,
    pub submission_id: Option<Uuid>,
    pub verifier_participation_id: WorkspaceParticipationId,
    pub verifier_profile_id: AgentProfileId,
    pub rationale: String,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionObligationView {
    pub obligation_id: Uuid,
    pub assignee_participation_id: WorkspaceParticipationId,
    pub assignee_profile_id: AgentProfileId,
    pub weight: u64,
    pub acceptance_criteria: String,
    pub due_at_ms: i64,
    pub status: ObligationStatus,
    /// Sequence of the current verdict; `0` when there is none.
    pub verdict_sequence: u64,
    pub submissions: Vec<MissionSubmissionView>,
    pub verdicts: Vec<MissionVerdictView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionEvidenceView {
    pub evidence_id: Uuid,
    pub kind: MissionEvidenceKind,
    pub summary: String,
    pub submission_id: Option<Uuid>,
    pub dag_run_id: Option<Uuid>,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionCandidateView {
    pub participation_id: WorkspaceParticipationId,
    pub profile_id: AgentProfileId,
    pub joined: bool,
    pub recorded_response: Option<MissionCandidateResponse>,
    pub effective_response: EffectiveCandidateResponse,
    pub evidence: Vec<MissionEvidenceView>,
}

/// Exact integer performance totals; R = accepted / obligation weight.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissionPerformance {
    pub accepted_weight: u64,
    pub obligation_weight: u64,
    pub pending_weight: u64,
    pub state: MissionPerformanceState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissionMemberPerformance {
    pub participation_id: WorkspaceParticipationId,
    pub profile_id: AgentProfileId,
    pub joined: bool,
    pub candidate: bool,
    pub performance: MissionPerformance,
}

/// One immutable member snapshot of a disposition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissionDispositionMember {
    pub participation_id: WorkspaceParticipationId,
    pub candidate: bool,
    pub effective_response: Option<EffectiveCandidateResponse>,
    pub substantive_work_evidence_id: Option<Uuid>,
    pub qualification_evidence_id: Option<Uuid>,
    pub tied: bool,
    pub performance: MissionPerformance,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionDispositionView {
    pub disposition_id: Uuid,
    pub sequence: u64,
    pub kind: MissionDispositionKind,
    pub fact_revision: u64,
    pub leadership_revision_before: u64,
    pub leadership_revision_after: Option<u64>,
    pub merit_outcome: Option<MissionMeritOutcome>,
    pub selected_participation_id: Option<WorkspaceParticipationId>,
    pub hold_reason: Option<MissionHoldReason>,
    pub hold_candidate_participation_id: Option<WorkspaceParticipationId>,
    pub leaderless_reason: Option<MissionLeaderlessReason>,
    pub tied_candidate_participation_ids: Vec<WorkspaceParticipationId>,
    pub revalidated: bool,
    pub reason: Option<String>,
    pub members: Vec<MissionDispositionMember>,
    pub recorded_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissionPlanView {
    pub plan_id: Uuid,
    pub state: MissionPlanState,
    pub revision: u64,
    pub t0_commit_at_ms: i64,
    pub t1_submission_cutoff_ms: i64,
    pub t2_checkpoint_ms: i64,
    pub started_at_ms: Option<i64>,
    pub fact_revision: u64,
    pub candidates: Vec<MissionCandidateView>,
    pub obligations: Vec<MissionObligationView>,
    /// Empty while the plan is a draft.
    pub ledger: Vec<MissionMemberPerformance>,
    /// Sequence order.
    pub dispositions: Vec<MissionDispositionView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationMissionView {
    pub mission_id: Uuid,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub purpose: String,
    pub state: MissionState,
    pub close_reason: Option<MissionCloseReason>,
    pub revision: u64,
    pub created_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub plan: Option<MissionPlanView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationMissionSummary {
    pub mission_id: Uuid,
    pub purpose: String,
    pub state: MissionState,
    pub close_reason: Option<MissionCloseReason>,
    pub created_at_ms: i64,
    pub closed_at_ms: Option<i64>,
    pub plan_state: Option<MissionPlanState>,
    pub latest_disposition_kind: Option<MissionDispositionKind>,
    pub merit_outcome: Option<MissionMeritOutcome>,
}

/// Result of a Mission mutation or its exact replay. The Mission and the
/// Team leadership are read in the same transaction as the mutation; a
/// replay returns the current state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationMissionReceipt {
    pub mission: OrganizationMissionView,
    pub leadership: OrganizationTeamLeadership,
    pub replayed: bool,
}

/// The newest Missions of one Team with its current leadership.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamMissions {
    pub team_id: Uuid,
    pub leadership: OrganizationTeamLeadership,
    pub missions: Vec<OrganizationMissionSummary>,
}

/// Closed Mission rejections; carried by `OrganizationError::Mission`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OrganizationMissionRejection {
    #[error("invalid mission plan: {0}")]
    InvalidPlan(&'static str),
    #[error("mission not found")]
    MissionNotFound,
    #[error("obligation not found")]
    ObligationNotFound,
    #[error("submission not found for this obligation or candidate")]
    SubmissionNotFound,
    #[error("identity is already used")]
    IdentityConflict,
    #[error("the team already has an open mission")]
    MissionAlreadyOpen,
    #[error("mission is not open")]
    MissionNotOpen,
    #[error("plan identity does not match the mission plan")]
    PlanConflict,
    #[error("stale plan revision")]
    StalePlanRevision,
    #[error("plan already started")]
    PlanAlreadyStarted,
    #[error("plan not started")]
    PlanNotStarted,
    #[error("submission cutoff is not after the server commit time")]
    PlanTimelineInvalid,
    #[error("plan start is outside [T0, T1)")]
    PlanStartOutsideWindow,
    #[error("assignee or candidate is not a joined team member")]
    AssigneeNotJoined,
    #[error("participation is not a candidate of this plan")]
    NotACandidate,
    #[error("initial merit selection does not apply to this team")]
    InitialMeritNotApplicable,
    #[error("a late submission cannot be accepted")]
    LateSubmissionNotAcceptable,
    #[error("confirmed unfulfilled requires the submission cutoff to have passed")]
    VerdictBeforeCutoff,
    #[error("the verifier is the obligation assignee")]
    VerifierIsAssignee,
    #[error("the verifier is not eligible")]
    VerifierNotEligible,
    #[error("stale verdict sequence")]
    StaleVerdictSequence,
    #[error("dag run reference is not staffed by this team")]
    DagRunReferenceInvalid,
    #[error("mission record limit reached")]
    RecordLimitReached,
    #[error("decision checkpoint not reached")]
    CheckpointNotReached,
    #[error("stale fact revision")]
    StaleFactRevision,
    #[error("stale leadership revision")]
    StaleLeadershipRevision,
    #[error("revalidated candidate set does not match the non-declined candidates")]
    RevalidationSetMismatch,
}
