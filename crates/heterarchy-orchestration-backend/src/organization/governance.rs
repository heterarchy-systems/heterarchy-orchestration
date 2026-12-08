//! Organization Team governance internal HTTP routes (organization slice 3):
//! recall and the PROVISIONAL single-nominee successor election.
//!
//! Local operator only. Each POST maps one body onto one Operations command
//! executed in a single transaction with the trusted server clock; the body
//! of every POST is the motion, the Team leadership read in the same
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
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_operations::organization::governance::{
    BallotChoice, OrganizationGovernanceCommand, OrganizationGovernanceRejection,
    OrganizationGovernanceRequest,
};
use heterarchy_orchestration_operations::organization::{OrganizationError, OrganizationId};
use uuid::Uuid;

use super::mission::{participation, trusted_now};
use super::{OrganizationReply, observed_at, organization_path, project, reply};
use crate::wire::organization_governance::{
    OrganizationBallotRecordRequest, OrganizationGovernanceResponse,
    OrganizationMotionCloseRequest, OrganizationMotionReadResponse, OrganizationRecallOpenRequest,
    OrganizationSuccessorElectionOpenRequest, OrganizationTeamGovernanceResponse,
};
use crate::{ApiError, BackendState, canonical_uuid};

const PREFIX: &str = "/internal/v1/organizations/{organization_id}/teams/{team_id}/governance";

pub(super) fn routes() -> Router<BackendState> {
    let path = |suffix: &str| format!("{PREFIX}{suffix}");
    Router::new()
        .route(PREFIX, get(team_governance))
        .route(&path("/recalls/open"), post(open_recall))
        .route(&path("/successor-elections/open"), post(open_election))
        .route(&path("/motions/{motion_id}"), get(read))
        .route(
            &path("/motions/{motion_id}/ballots/record"),
            post(record_ballot),
        )
        .route(&path("/motions/{motion_id}/close"), post(close))
}

/// Status, code and message of one governance rejection.
pub(super) const fn error_parts(
    rejection: OrganizationGovernanceRejection,
) -> (StatusCode, &'static str, &'static str) {
    use OrganizationGovernanceRejection as R;
    let status = match rejection {
        R::MotionNotFound => StatusCode::NOT_FOUND,
        _ => StatusCode::CONFLICT,
    };
    (status, code(rejection), message(rejection))
}

const fn code(rejection: OrganizationGovernanceRejection) -> &'static str {
    use OrganizationGovernanceRejection as R;
    match rejection {
        R::MotionNotFound => "MOTION_NOT_FOUND",
        R::IdentityConflict => "IDENTITY_CONFLICT",
        R::StaleLeadershipRevision => "STALE_LEADERSHIP_REVISION",
        R::MotionAlreadyOpen => "MOTION_ALREADY_OPEN",
        R::MotionNotOpen => "MOTION_NOT_OPEN",
        R::RecallNotApplicable => "RECALL_NOT_APPLICABLE",
        R::ElectionNotApplicable => "ELECTION_NOT_APPLICABLE",
        R::RecallLockedOut => "RECALL_LOCKED_OUT",
        R::ElectorateInsufficient => "ELECTORATE_INSUFFICIENT",
        R::NomineeNotJoined => "NOMINEE_NOT_JOINED",
        R::VoterNotInElectorate => "VOTER_NOT_IN_ELECTORATE",
        R::VoterNotJoined => "VOTER_NOT_JOINED",
        R::BallotAlreadyRecorded => "BALLOT_ALREADY_RECORDED",
        R::MotionDeadlinePassed => "MOTION_DEADLINE_PASSED",
        R::MotionDeadlineNotReached => "MOTION_DEADLINE_NOT_REACHED",
    }
}

const fn message(rejection: OrganizationGovernanceRejection) -> &'static str {
    use OrganizationGovernanceRejection as R;
    match rejection {
        R::MotionNotFound => "The motion does not exist in this Team.",
        R::IdentityConflict => "The client-chosen motion id is already used.",
        R::StaleLeadershipRevision => "The Team leadership changed since the expected revision.",
        R::MotionAlreadyOpen => "The Team already has an open motion.",
        R::MotionNotOpen => "The motion is closed.",
        R::RecallNotApplicable => "A recall needs an active Team Leader.",
        R::ElectionNotApplicable => {
            "A successor election needs a leaderless Team whose leader was recalled or vacated; a Team that never had a leader uses the initial merit selection."
        }
        R::RecallLockedOut => "A recall that missed its quorum locks new recalls of this Team.",
        R::ElectorateInsufficient => "Fewer than two members are eligible to vote.",
        R::NomineeNotJoined => "The nominee is not a joined Team member.",
        R::VoterNotInElectorate => "The voter is not in the electorate frozen at open.",
        R::VoterNotJoined => "The voter left the Team after the motion opened.",
        R::BallotAlreadyRecorded => "The voter already recorded a ballot on this motion.",
        R::MotionDeadlinePassed => "The decision window of the motion has closed.",
        R::MotionDeadlineNotReached => "The motion can be tallied only from its deadline.",
    }
}

type GovernanceReply = OrganizationReply<OrganizationGovernanceResponse>;

/// Path scope of every governance command.
struct Scope {
    organization: OrganizationId,
    team: Uuid,
}

impl Scope {
    fn new(organization: &str, team: &str) -> Result<Self, ApiError> {
        Ok(Self {
            organization: organization_path(organization)?,
            team: canonical_uuid(team)?,
        })
    }

    const fn request(
        self,
        request_id: Uuid,
        motion_id: Uuid,
        command: OrganizationGovernanceCommand,
    ) -> OrganizationGovernanceRequest {
        OrganizationGovernanceRequest {
            request_id,
            organization_id: self.organization,
            team_id: self.team,
            motion_id,
            command,
        }
    }
}

async fn execute(
    state: BackendState,
    principal: AuthenticatedPrincipal,
    status: StatusCode,
    request: OrganizationGovernanceRequest,
) -> Result<GovernanceReply, ApiError> {
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(
                runtime.execute_organization_governance(&request, trusted_now),
                |receipt| Ok(projection::governance_response(&receipt)),
            )
        })
        .await?;
    Ok(reply(status, outcome))
}

async fn open_recall(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationRecallOpenRequest>,
) -> Result<GovernanceReply, ApiError> {
    let request = Scope::new(&organization, &team)?.request(
        canonical_uuid(&body.request_id)?,
        canonical_uuid(&body.motion_id)?,
        OrganizationGovernanceCommand::OpenRecall {
            expected_leadership_revision: body.expected_leadership_revision,
        },
    );
    execute(state, principal, StatusCode::CREATED, request).await
}

async fn open_election(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationSuccessorElectionOpenRequest>,
) -> Result<GovernanceReply, ApiError> {
    let request = Scope::new(&organization, &team)?.request(
        canonical_uuid(&body.request_id)?,
        canonical_uuid(&body.motion_id)?,
        OrganizationGovernanceCommand::OpenSuccessorElection {
            expected_leadership_revision: body.expected_leadership_revision,
            nominee_participation_id: participation(&body.nominee_participation_id)?,
        },
    );
    execute(state, principal, StatusCode::CREATED, request).await
}

async fn record_ballot(
    State(state): State<BackendState>,
    Path((organization, team, motion)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationBallotRecordRequest>,
) -> Result<GovernanceReply, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let motion_id = canonical_uuid(&motion)?;
    let request_id = canonical_uuid(&body.request_id)?;
    let voter_participation_id = participation(&body.voter_participation_id)?;
    let Some(choice) = BallotChoice::parse(&body.choice) else {
        return Ok(OrganizationReply::Rejected(
            OrganizationError::InvalidInput("ballot choice"),
        ));
    };
    let request = scope.request(
        request_id,
        motion_id,
        OrganizationGovernanceCommand::RecordBallot {
            voter_participation_id,
            choice,
        },
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn close(
    State(state): State<BackendState>,
    Path((organization, team, motion)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationMotionCloseRequest>,
) -> Result<GovernanceReply, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let motion_id = canonical_uuid(&motion)?;
    let request = scope.request(
        canonical_uuid(&body.request_id)?,
        motion_id,
        OrganizationGovernanceCommand::Close {
            expected_leadership_revision: body.expected_leadership_revision,
        },
    );
    execute(state, principal, StatusCode::OK, request).await
}

async fn team_governance(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationTeamGovernanceResponse>, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let now = observed_at()?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_team_governance(scope.organization, scope.team, now),
                |governance| Ok(projection::team_governance_response(&governance)),
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn read(
    State(state): State<BackendState>,
    Path((organization, team, motion)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationMotionReadResponse>, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let motion_id = canonical_uuid(&motion)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_motion(scope.organization, scope.team, motion_id),
                |motion| {
                    Ok(OrganizationMotionReadResponse {
                        motion: projection::motion_wire(&motion),
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}
