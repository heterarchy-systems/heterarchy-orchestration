//! Organization Mission internal HTTP routes (organization slice 2).
//!
//! Local operator only. Each POST maps one body onto one Operations command
//! executed in a single transaction with the trusted server clock; the body
//! of every POST is the Mission, the Team leadership read in the same
//! transaction, and the replay flag. Malformed identities fail with
//! `INVALID_IDENTITY`, unknown enum labels with `INVALID_INPUT`, both before
//! any catalog work.

mod projection;

use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    routing::{get, post},
};
use forge_domain::{AuthenticatedPrincipal, TimestampMillis};
use heterarchy_orchestration_operations::organization::mission::{
    EvaluateMissionDisposition, MissionCandidateResponse, MissionEvidenceKind,
    MissionObligationInput, MissionVerdictInput, OrganizationMissionCommand,
    OrganizationMissionRejection, OrganizationMissionRequest, PublishMissionPlan,
    RecordMissionCandidateEvidence, RecordMissionSubmission, RecordMissionVerdict, ReplanMission,
};
use heterarchy_orchestration_operations::organization::{OrganizationError, OrganizationId};
use heterarchy_orchestration_operations::{OperationsError, WorkspaceParticipationId};
use uuid::Uuid;

use super::{OrganizationReply, organization_path, project, reply};
use crate::wire::organization_mission::{
    OrganizationMissionCandidateEvidenceRequest, OrganizationMissionCandidateResponseRequest,
    OrganizationMissionCloseRequest, OrganizationMissionCreateRequest,
    OrganizationMissionEvaluateRequest, OrganizationMissionPlanPublishRequest,
    OrganizationMissionPlanStartRequest, OrganizationMissionReadResponse,
    OrganizationMissionReplanRequest, OrganizationMissionResponse,
    OrganizationMissionSubmissionRequest, OrganizationMissionVerdictRequest,
    OrganizationTeamMissionsResponse,
};
use crate::{ApiError, BackendState, canonical_uuid, current_timestamp_millis};

const PREFIX: &str = "/internal/v1/organizations/{organization_id}/teams/{team_id}/missions";

pub(super) fn routes() -> Router<BackendState> {
    let path = |suffix: &str| format!("{PREFIX}{suffix}");
    Router::new()
        .route(PREFIX, get(list))
        .route(&path("/create"), post(create))
        .route(&path("/{mission_id}"), get(read))
        .route(&path("/{mission_id}/close"), post(close))
        .route(&path("/{mission_id}/plan/publish"), post(publish_plan))
        .route(&path("/{mission_id}/plan/start"), post(start_plan))
        .route(
            &path("/{mission_id}/submissions/record"),
            post(record_submission),
        )
        .route(&path("/{mission_id}/verdicts/record"), post(record_verdict))
        .route(
            &path("/{mission_id}/candidates/{participation_id}/responses/record"),
            post(record_candidate_response),
        )
        .route(
            &path("/{mission_id}/candidates/{participation_id}/evidence/record"),
            post(record_candidate_evidence),
        )
        .route(&path("/{mission_id}/dispositions/evaluate"), post(evaluate))
        .route(&path("/{mission_id}/dispositions/replan"), post(replan))
}

/// Status, code and message of one Mission rejection.
pub(super) const fn error_parts(
    rejection: OrganizationMissionRejection,
) -> (StatusCode, &'static str, &'static str) {
    use OrganizationMissionRejection as R;
    let status = match rejection {
        R::InvalidPlan(_) => StatusCode::UNPROCESSABLE_ENTITY,
        R::MissionNotFound | R::ObligationNotFound | R::SubmissionNotFound => StatusCode::NOT_FOUND,
        _ => StatusCode::CONFLICT,
    };
    (status, code(rejection), message(rejection))
}

const fn code(rejection: OrganizationMissionRejection) -> &'static str {
    use OrganizationMissionRejection as R;
    match rejection {
        R::InvalidPlan(_) => "INVALID_PLAN",
        R::MissionNotFound => "MISSION_NOT_FOUND",
        R::ObligationNotFound => "OBLIGATION_NOT_FOUND",
        R::SubmissionNotFound => "SUBMISSION_NOT_FOUND",
        R::IdentityConflict => "IDENTITY_CONFLICT",
        R::MissionAlreadyOpen => "MISSION_ALREADY_OPEN",
        R::MissionNotOpen => "MISSION_NOT_OPEN",
        R::PlanConflict => "PLAN_CONFLICT",
        R::StalePlanRevision => "STALE_PLAN_REVISION",
        R::PlanAlreadyStarted => "PLAN_ALREADY_STARTED",
        R::PlanNotStarted => "PLAN_NOT_STARTED",
        R::PlanTimelineInvalid => "PLAN_TIMELINE_INVALID",
        R::PlanStartOutsideWindow => "PLAN_START_OUTSIDE_WINDOW",
        R::AssigneeNotJoined => "ASSIGNEE_NOT_JOINED",
        R::NotACandidate => "NOT_A_CANDIDATE",
        R::InitialMeritNotApplicable => "INITIAL_MERIT_NOT_APPLICABLE",
        R::LateSubmissionNotAcceptable => "LATE_SUBMISSION_NOT_ACCEPTABLE",
        R::VerdictBeforeCutoff => "VERDICT_BEFORE_CUTOFF",
        R::VerifierIsAssignee => "VERIFIER_IS_ASSIGNEE",
        R::VerifierNotEligible => "VERIFIER_NOT_ELIGIBLE",
        R::StaleVerdictSequence => "STALE_VERDICT_SEQUENCE",
        R::DagRunReferenceInvalid => "DAG_RUN_REFERENCE_INVALID",
        R::RecordLimitReached => "MISSION_RECORD_LIMIT_REACHED",
        R::CheckpointNotReached => "CHECKPOINT_NOT_REACHED",
        R::StaleFactRevision => "STALE_FACT_REVISION",
        R::StaleLeadershipRevision => "STALE_LEADERSHIP_REVISION",
        R::RevalidationSetMismatch => "REVALIDATION_SET_MISMATCH",
    }
}

const fn message(rejection: OrganizationMissionRejection) -> &'static str {
    use OrganizationMissionRejection as R;
    match rejection {
        R::InvalidPlan(_) => {
            "The evaluation plan is inconsistent: a candidate without an obligation, a duplicate id, or a checkpoint before the cutoff."
        }
        R::MissionNotFound => "The Mission does not exist in this Team.",
        R::ObligationNotFound => "The obligation is not part of the started plan.",
        R::SubmissionNotFound => {
            "The cited submission does not belong to this obligation or candidate."
        }
        R::IdentityConflict => "The client-chosen id is already used.",
        R::MissionAlreadyOpen => "The Team already has an open Mission.",
        R::MissionNotOpen => "The Mission is closed.",
        R::PlanConflict => "The Mission already has a different plan.",
        R::StalePlanRevision => "The plan changed since the expected revision, or no plan exists.",
        R::PlanAlreadyStarted => "The plan has already started.",
        R::PlanNotStarted => "The plan has not started or has ended.",
        R::PlanTimelineInvalid => "The submission cutoff is not after the server publish time.",
        R::PlanStartOutsideWindow => {
            "The plan can start only between its publish time and its submission cutoff."
        }
        R::AssigneeNotJoined => "An assignee or candidate is not a joined Team member.",
        R::NotACandidate => "The participation is not a candidate of the started plan.",
        R::InitialMeritNotApplicable => {
            "Initial merit selection needs a leaderless Team that never had a leader."
        }
        R::LateSubmissionNotAcceptable => "A submission after the cutoff cannot be accepted.",
        R::VerdictBeforeCutoff => {
            "An obligation can be confirmed unfulfilled only after the cutoff."
        }
        R::VerifierIsAssignee => "The assignee cannot verify their own obligation.",
        R::VerifierNotEligible => {
            "The verifier is not the Orchestrator or an eligible joined member."
        }
        R::StaleVerdictSequence => "The obligation's verdicts changed since the expected sequence.",
        R::DagRunReferenceInvalid => "The DAG run is not staffed by this Organization Team.",
        R::RecordLimitReached => "The Mission record bound is reached.",
        R::CheckpointNotReached => "The decision checkpoint has not been reached.",
        R::StaleFactRevision => "The plan facts changed since the expected revision.",
        R::StaleLeadershipRevision => "The Team leadership changed since the expected revision.",
        R::RevalidationSetMismatch => {
            "The revalidated candidate set differs from the non-declined candidates."
        }
    }
}

type MissionReply = OrganizationReply<OrganizationMissionResponse>;

pub(super) fn participation(raw: &str) -> Result<WorkspaceParticipationId, ApiError> {
    WorkspaceParticipationId::from_uuid(canonical_uuid(raw)?).map_err(|_| ApiError::InvalidIdentity)
}

fn optional_uuid(raw: Option<&str>) -> Result<Option<Uuid>, ApiError> {
    raw.map(canonical_uuid).transpose()
}

/// The trusted server clock, sampled by Operations after its lock.
pub(super) fn trusted_now() -> Result<TimestampMillis, OperationsError> {
    current_timestamp_millis()
        .ok()
        .and_then(|now| TimestampMillis::new(now).ok())
        .ok_or_else(|| OperationsError::Io(std::io::Error::other("trusted clock unavailable")))
}

/// Path scope of every Mission command.
struct Scope {
    organization: OrganizationId,
    team: Uuid,
    mission: Uuid,
}

impl Scope {
    fn new(organization: &str, team: &str, mission: &str) -> Result<Self, ApiError> {
        Ok(Self {
            organization: organization_path(organization)?,
            team: canonical_uuid(team)?,
            mission: canonical_uuid(mission)?,
        })
    }

    const fn request(
        self,
        request_id: Uuid,
        command: OrganizationMissionCommand,
    ) -> OrganizationMissionRequest {
        OrganizationMissionRequest {
            request_id,
            organization_id: self.organization,
            team_id: self.team,
            mission_id: self.mission,
            command,
        }
    }
}

async fn execute(
    state: BackendState,
    principal: AuthenticatedPrincipal,
    status: StatusCode,
    request: OrganizationMissionRequest,
) -> Result<MissionReply, ApiError> {
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(
                runtime.execute_organization_mission(&request, trusted_now),
                |receipt| Ok(projection::mission_response(&receipt)),
            )
        })
        .await?;
    Ok(reply(status, outcome))
}

const fn invalid(label: &'static str) -> MissionReply {
    OrganizationReply::Rejected(OrganizationError::InvalidInput(label))
}

async fn create(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionCreateRequest>,
) -> Result<MissionReply, ApiError> {
    let scope = Scope::new(&organization, &team, &body.mission_id)?;
    let request = scope.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::Create {
            purpose: body.purpose,
        },
    );
    execute(state, principal, StatusCode::CREATED, request).await
}

async fn close(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionCloseRequest>,
) -> Result<MissionReply, ApiError> {
    let request = Scope::new(&organization, &team, &mission)?.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::Close,
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn publish_plan(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionPlanPublishRequest>,
) -> Result<MissionReply, ApiError> {
    let scope = Scope::new(&organization, &team, &mission)?;
    let publish = PublishMissionPlan {
        plan_id: canonical_uuid(&body.plan_id)?,
        expected_plan_revision: body.expected_plan_revision,
        t1_submission_cutoff_ms: body.t1_submission_cutoff_ms,
        t2_checkpoint_ms: body.t2_checkpoint_ms,
        candidate_participation_ids: body
            .candidate_participation_ids
            .iter()
            .map(|raw| participation(raw))
            .collect::<Result<_, _>>()?,
        obligations: body
            .obligations
            .into_iter()
            .map(|obligation| {
                Ok(MissionObligationInput {
                    obligation_id: canonical_uuid(&obligation.obligation_id)?,
                    assignee_participation_id: participation(
                        &obligation.assignee_participation_id,
                    )?,
                    weight: obligation.weight,
                    acceptance_criteria: obligation.acceptance_criteria,
                })
            })
            .collect::<Result<_, ApiError>>()?,
    };
    let request = scope.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::PublishPlan(publish),
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn start_plan(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionPlanStartRequest>,
) -> Result<MissionReply, ApiError> {
    let request = Scope::new(&organization, &team, &mission)?.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::StartPlan {
            expected_plan_revision: body.expected_plan_revision,
        },
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn record_submission(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionSubmissionRequest>,
) -> Result<MissionReply, ApiError> {
    let request = Scope::new(&organization, &team, &mission)?.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::RecordSubmission(RecordMissionSubmission {
            submission_id: canonical_uuid(&body.submission_id)?,
            obligation_id: canonical_uuid(&body.obligation_id)?,
            summary: body.summary,
            dag_run_id: optional_uuid(body.dag_run_id.as_deref())?,
        }),
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn record_verdict(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionVerdictRequest>,
) -> Result<MissionReply, ApiError> {
    let scope = Scope::new(&organization, &team, &mission)?;
    let submission_id = optional_uuid(body.submission_id.as_deref())?;
    let verdict = match (body.verdict.as_str(), submission_id) {
        ("ACCEPTED", Some(submission_id)) => MissionVerdictInput::Accepted { submission_id },
        ("CONFIRMED_UNFULFILLED", None) => MissionVerdictInput::ConfirmedUnfulfilled,
        _ => return Ok(invalid("verdict and submission")),
    };
    let request = scope.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::RecordVerdict(RecordMissionVerdict {
            verdict_id: canonical_uuid(&body.verdict_id)?,
            obligation_id: canonical_uuid(&body.obligation_id)?,
            expected_verdict_sequence: body.expected_verdict_sequence,
            verdict,
            verifier_participation_id: participation(&body.verifier_participation_id)?,
            rationale: body.rationale,
        }),
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn record_candidate_response(
    State(state): State<BackendState>,
    Path((organization, team, mission, candidate)): Path<(String, String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionCandidateResponseRequest>,
) -> Result<MissionReply, ApiError> {
    let scope = Scope::new(&organization, &team, &mission)?;
    let participation_id = participation(&candidate)?;
    let Some(response) = MissionCandidateResponse::parse(&body.response) else {
        return Ok(invalid("candidate response"));
    };
    let request = scope.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::RecordCandidateResponse {
            participation_id,
            response,
        },
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn record_candidate_evidence(
    State(state): State<BackendState>,
    Path((organization, team, mission, candidate)): Path<(String, String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionCandidateEvidenceRequest>,
) -> Result<MissionReply, ApiError> {
    let scope = Scope::new(&organization, &team, &mission)?;
    let participation_id = participation(&candidate)?;
    let Some(kind) = MissionEvidenceKind::parse(&body.kind) else {
        return Ok(invalid("evidence kind"));
    };
    let request = scope.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::RecordCandidateEvidence(RecordMissionCandidateEvidence {
            participation_id,
            evidence_id: canonical_uuid(&body.evidence_id)?,
            kind,
            summary: body.summary,
            submission_id: optional_uuid(body.submission_id.as_deref())?,
            dag_run_id: optional_uuid(body.dag_run_id.as_deref())?,
        }),
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn evaluate(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionEvaluateRequest>,
) -> Result<MissionReply, ApiError> {
    let request = Scope::new(&organization, &team, &mission)?.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::EvaluateDisposition(EvaluateMissionDisposition {
            disposition_id: canonical_uuid(&body.disposition_id)?,
            expected_fact_revision: body.expected_fact_revision,
            expected_leadership_revision: body.expected_leadership_revision,
            revalidated_eligible_candidate_ids: body
                .revalidated_eligible_candidate_ids
                .map(|ids| ids.iter().map(|raw| participation(raw)).collect())
                .transpose()?,
        }),
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn replan(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMissionReplanRequest>,
) -> Result<MissionReply, ApiError> {
    let request = Scope::new(&organization, &team, &mission)?.request(
        canonical_uuid(&body.request_id)?,
        OrganizationMissionCommand::Replan(ReplanMission {
            disposition_id: canonical_uuid(&body.disposition_id)?,
            expected_fact_revision: body.expected_fact_revision,
            reason: body.reason,
        }),
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn list(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationTeamMissionsResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let team_id = canonical_uuid(&team)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_team_missions(organization_id, team_id),
                |missions| Ok(projection::team_missions_response(&missions)),
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn read(
    State(state): State<BackendState>,
    Path((organization, team, mission)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationMissionReadResponse>, ApiError> {
    let scope = Scope::new(&organization, &team, &mission)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_mission(scope.organization, scope.team, scope.mission),
                |mission| {
                    Ok(OrganizationMissionReadResponse {
                        mission: projection::mission_wire(&mission),
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}
