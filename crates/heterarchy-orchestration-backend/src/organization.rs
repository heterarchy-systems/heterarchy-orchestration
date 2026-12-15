//! Native Organization internal HTTP routes.
//!
//! Local operator only in this slice. Domain rejections use the shared error
//! envelope with Organization-specific codes; malformed identities fail with
//! `INVALID_IDENTITY` before any catalog work.

mod governance;
mod mission;
mod projection;
mod situation_board;

use std::borrow::Cow;

use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use forge_domain::{AuthenticatedPrincipal, TimestampMillis, WorkspaceId};
use heterarchy_orchestration_operations::WorkspaceParticipationId;
use heterarchy_orchestration_operations::organization::{
    AddOrganizationTeamMemberCommand, ArchiveOrganizationCommand, CreateOrganizationCommand,
    CreateOrganizationTeamCommand, OrganizationError, OrganizationId, OrganizationTeamMemberInput,
    RemoveOrganizationTeamMemberCommand, RetireOrganizationTeamCommand,
};
use heterarchy_orchestration_runtime::RuntimeError;
use heterarchy_orchestration_runtime::organization::OrganizationOutcome;
use heterarchy_orchestration_sessions::AgentProfileId;
use serde::Serialize;

use crate::wire::organization::{
    OrganizationArchiveRequest, OrganizationArchiveResponse, OrganizationCreateRequest,
    OrganizationCreateResponse, OrganizationLedgerResponse, OrganizationListResponse,
    OrganizationTeamCreateRequest, OrganizationTeamMemberAddRequest,
    OrganizationTeamMemberRemoveRequest, OrganizationTeamMemberRequest, OrganizationTeamResponse,
    OrganizationTeamRetireRequest, WorkspaceOrganizationResponse,
};
use crate::{ApiError, BackendState, canonical_uuid, current_timestamp_millis};

pub(crate) fn routes() -> Router<BackendState> {
    Router::new()
        .route("/internal/v1/organizations", get(list))
        .route("/internal/v1/organizations/create", post(create))
        .route(
            "/internal/v1/workspaces/{workspace_id}/organization",
            get(workspace_organization),
        )
        .route(
            "/internal/v1/organizations/{organization_id}/archive",
            post(archive),
        )
        .route(
            "/internal/v1/organizations/{organization_id}/ledger",
            get(ledger),
        )
        .route(
            "/internal/v1/organizations/{organization_id}/teams/create",
            post(create_team),
        )
        .route(
            "/internal/v1/organizations/{organization_id}/teams/{team_id}/members/add",
            post(add_member),
        )
        .route(
            "/internal/v1/organizations/{organization_id}/teams/{team_id}/members/remove",
            post(remove_member),
        )
        .route(
            "/internal/v1/organizations/{organization_id}/teams/{team_id}/retire",
            post(retire_team),
        )
        .merge(mission::routes())
        .merge(governance::routes())
        .merge(situation_board::routes())
}

/// Status, code and message of one Organization domain rejection. Only
/// `ORGANIZATION_BUSY` carries a formatted message naming its non-zero
/// activity categories; every other message is static.
pub(crate) fn error_parts(
    error: &OrganizationError,
) -> (StatusCode, &'static str, Cow<'static, str>) {
    if let OrganizationError::OrganizationBusy(activity) = error {
        return (
            StatusCode::CONFLICT,
            "ORGANIZATION_BUSY",
            Cow::Owned(format!(
                "The Organization still has running work or open governance: {}.",
                activity.busy_summary()
            )),
        );
    }
    let (status, code, message) = static_error_parts(error);
    (status, code, Cow::Borrowed(message))
}

#[allow(clippy::too_many_lines)]
const fn static_error_parts(error: &OrganizationError) -> (StatusCode, &'static str, &'static str) {
    match error {
        OrganizationError::OrganizationNotFound => (
            StatusCode::NOT_FOUND,
            "ORGANIZATION_NOT_FOUND",
            "The native Organization does not exist or is not active.",
        ),
        OrganizationError::ScopeConflict => (
            StatusCode::CONFLICT,
            "ORGANIZATION_SCOPE_CONFLICT",
            "The identity is already a Workspace or otherwise not usable as a native Organization.",
        ),
        OrganizationError::WorkspaceScopeNotActive => (
            StatusCode::CONFLICT,
            "WORKSPACE_SCOPE_NOT_ACTIVE",
            "The Workspace scope is not registered or not active.",
        ),
        OrganizationError::WorkspaceHasOrganization => (
            StatusCode::CONFLICT,
            "WORKSPACE_HAS_ORGANIZATION",
            "The Workspace already has an ACTIVE native Organization.",
        ),
        OrganizationError::OrganizationArchived => (
            StatusCode::CONFLICT,
            "ORGANIZATION_ARCHIVED",
            "The native Organization is already archived.",
        ),
        OrganizationError::OrganizationBusy(_) => (
            StatusCode::CONFLICT,
            "ORGANIZATION_BUSY",
            "The Organization still has running work or open governance.",
        ),
        OrganizationError::ProjectMismatch => (
            StatusCode::CONFLICT,
            "ORGANIZATION_PROJECT_MISMATCH",
            "The native Organization is not linked to the run Workspace.",
        ),
        OrganizationError::RequestIdReused => (
            StatusCode::CONFLICT,
            "REQUEST_ID_REUSED",
            "The request id was already used with a different payload.",
        ),
        OrganizationError::ProfileNotFound => (
            StatusCode::NOT_FOUND,
            "PROFILE_NOT_FOUND",
            "An Agent Profile does not exist or is retired.",
        ),
        OrganizationError::TeamNotFound | OrganizationError::MemberNotFound => (
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "The requested Orchestration resource was not found.",
        ),
        OrganizationError::TeamIdConflict => (
            StatusCode::CONFLICT,
            "ORCHESTRATION_CONFLICT",
            "The team id is already used.",
        ),
        OrganizationError::TeamCapReached => (
            StatusCode::CONFLICT,
            "ORG_TEAM_CAP_REACHED",
            "The Organization already has its maximum number of Teams.",
        ),
        OrganizationError::AgentCapReached => (
            StatusCode::CONFLICT,
            "ORG_AGENT_CAP_REACHED",
            "The Organization already has its maximum number of Agents.",
        ),
        OrganizationError::TeamMemberCapReached => (
            StatusCode::CONFLICT,
            "TEAM_MEMBER_CAP_REACHED",
            "The Team already has its maximum number of members.",
        ),
        OrganizationError::TeamMinMembers => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "TEAM_MIN_MEMBERS",
            "A Team needs at least two members when it is formed.",
        ),
        OrganizationError::HomeTeamConflict => (
            StatusCode::CONFLICT,
            "HOME_TEAM_CONFLICT",
            "An Agent already has a Home Team in this Organization.",
        ),
        OrganizationError::OrchestratorMembershipForbidden => (
            StatusCode::CONFLICT,
            "ORCHESTRATOR_TEAM_MEMBERSHIP_FORBIDDEN",
            "The Orchestrator may not be a Team member.",
        ),
        OrganizationError::TeamModelForbidden => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "ORG_TEAM_MODEL_FORBIDDEN",
            "A member's model is excluded by the Organization model policy.",
        ),
        OrganizationError::StaleTeamRevision => (
            StatusCode::CONFLICT,
            "STALE_TEAM_REVISION",
            "The Team changed since the expected revision.",
        ),
        OrganizationError::TeamNotActive => (
            StatusCode::CONFLICT,
            "TEAM_NOT_ACTIVE",
            "The Team is retired.",
        ),
        OrganizationError::InvalidInput(_) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
            "The Organization input violates a bounded contract.",
        ),
        OrganizationError::Mission(rejection) => mission::error_parts(*rejection),
        OrganizationError::Governance(rejection) => governance::error_parts(*rejection),
        OrganizationError::Operations(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "ORCHESTRATION_UNAVAILABLE",
            "The Orchestration runtime is temporarily unavailable.",
        ),
    }
}

/// Success body or Organization domain rejection.
pub(crate) enum OrganizationReply<T> {
    Success(StatusCode, T),
    Rejected(OrganizationError),
}

/// Organization rejection envelope: the shared `{code, message, retryable}`
/// shape with a message that may be formatted.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct OrganizationErrorBody {
    code: &'static str,
    message: Cow<'static, str>,
    retryable: bool,
}

impl<T: Serialize> IntoResponse for OrganizationReply<T> {
    fn into_response(self) -> Response {
        match self {
            Self::Success(status, body) => (status, Json(body)).into_response(),
            Self::Rejected(error) => {
                let (status, code, message) = error_parts(&error);
                (
                    status,
                    Json(OrganizationErrorBody {
                        code,
                        message,
                        retryable: false,
                    }),
                )
                    .into_response()
            }
        }
    }
}

fn reply<T>(status: StatusCode, outcome: Result<T, OrganizationError>) -> OrganizationReply<T> {
    match outcome {
        Ok(body) => OrganizationReply::Success(status, body),
        Err(error) => OrganizationReply::Rejected(error),
    }
}

fn organization_path(raw: &str) -> Result<OrganizationId, ApiError> {
    OrganizationId::from_uuid(canonical_uuid(raw)?).map_err(|_| ApiError::InvalidIdentity)
}

fn profile_id(raw: &str) -> Result<AgentProfileId, ApiError> {
    AgentProfileId::from_uuid(canonical_uuid(raw)?).map_err(|_| ApiError::InvalidIdentity)
}

fn workspace_path(raw: &str) -> Result<WorkspaceId, ApiError> {
    Ok(WorkspaceId::from_uuid(canonical_uuid(raw)?))
}

fn observed_at() -> Result<TimestampMillis, ApiError> {
    TimestampMillis::new(current_timestamp_millis()?).map_err(|_| ApiError::Unavailable)
}

fn member_input(
    member: OrganizationTeamMemberRequest,
) -> Result<OrganizationTeamMemberInput, ApiError> {
    Ok(OrganizationTeamMemberInput {
        profile_id: profile_id(&member.profile_id)?,
        role: member.role,
        persona_skill_id: member.persona_skill_id,
    })
}

/// Map an Organization outcome and its projection into one reply.
fn project<T, U>(
    outcome: OrganizationOutcome<T>,
    projection: impl FnOnce(T) -> Result<U, RuntimeError>,
) -> Result<Result<U, OrganizationError>, RuntimeError> {
    match outcome? {
        Ok(value) => projection(value).map(Ok),
        Err(error) => Ok(Err(error)),
    }
}

async fn create(
    State(state): State<BackendState>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<OrganizationCreateRequest>,
) -> Result<OrganizationReply<OrganizationCreateResponse>, ApiError> {
    let command = CreateOrganizationCommand {
        request_id: canonical_uuid(&request.request_id)?,
        organization_id: organization_path(&request.organization_id)?,
        workspace_id: workspace_path(&request.workspace_id)?,
        display_name: request.display_name,
        purpose: request.purpose,
        orchestrator_profile_id: profile_id(&request.orchestrator_profile_id)?,
        observed_at: observed_at()?,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(runtime.create_organization(&command), |receipt| {
                Ok(OrganizationCreateResponse {
                    organization: projection::organization_wire(runtime, &receipt.organization)?,
                    replayed: receipt.replayed,
                })
            })
        })
        .await?;
    Ok(reply(StatusCode::CREATED, outcome))
}

async fn workspace_organization(
    State(state): State<BackendState>,
    Path(workspace): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<WorkspaceOrganizationResponse>, ApiError> {
    let workspace_id = workspace_path(&workspace)?;
    let response = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let read = runtime.workspace_organization(workspace_id)?;
            projection::workspace_organization_response(runtime, &read)
        })
        .await?;
    Ok(Json(response))
}

async fn archive(
    State(state): State<BackendState>,
    Path(organization): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<OrganizationArchiveRequest>,
) -> Result<OrganizationReply<OrganizationArchiveResponse>, ApiError> {
    let command = ArchiveOrganizationCommand {
        request_id: canonical_uuid(&request.request_id)?,
        organization_id: organization_path(&organization)?,
        observed_at: observed_at()?,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(runtime.archive_organization(&command), |receipt| {
                Ok(OrganizationArchiveResponse {
                    organization: projection::organization_wire(runtime, &receipt.organization)?,
                    replayed: receipt.replayed,
                })
            })
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn list(
    State(state): State<BackendState>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<OrganizationListResponse>, ApiError> {
    let response = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let organizations = runtime
                .list_organizations()?
                .iter()
                .map(|organization| projection::organization_wire(runtime, organization))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(OrganizationListResponse { organizations })
        })
        .await?;
    Ok(Json(response))
}

async fn ledger(
    State(state): State<BackendState>,
    Path(organization): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationLedgerResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(runtime.organization_ledger(organization_id), |ledger| {
                projection::ledger_response(runtime, &ledger)
            })
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn create_team(
    State(state): State<BackendState>,
    Path(organization): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<OrganizationTeamCreateRequest>,
) -> Result<OrganizationReply<OrganizationTeamResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let Ok(max_members) = u8::try_from(request.max_members) else {
        return Ok(OrganizationReply::Rejected(
            OrganizationError::InvalidInput("team maxMembers"),
        ));
    };
    let command = CreateOrganizationTeamCommand {
        request_id: canonical_uuid(&request.request_id)?,
        organization_id,
        team_id: canonical_uuid(&request.team_id)?,
        name: request.name,
        purpose: request.purpose,
        max_members,
        members: request
            .members
            .into_iter()
            .map(member_input)
            .collect::<Result<_, _>>()?,
        observed_at: observed_at()?,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(runtime.create_organization_team(&command), |receipt| {
                projection::team_response(runtime, &receipt)
            })
        })
        .await?;
    Ok(reply(StatusCode::CREATED, outcome))
}

async fn add_member(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<OrganizationTeamMemberAddRequest>,
) -> Result<OrganizationReply<OrganizationTeamResponse>, ApiError> {
    let command = AddOrganizationTeamMemberCommand {
        request_id: canonical_uuid(&request.request_id)?,
        organization_id: organization_path(&organization)?,
        team_id: canonical_uuid(&team)?,
        expected_team_revision: request.expected_team_revision,
        member: OrganizationTeamMemberInput {
            profile_id: profile_id(&request.profile_id)?,
            role: request.role,
            persona_skill_id: request.persona_skill_id,
        },
        observed_at: observed_at()?,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(runtime.add_organization_team_member(&command), |receipt| {
                projection::team_response(runtime, &receipt)
            })
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn remove_member(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<OrganizationTeamMemberRemoveRequest>,
) -> Result<OrganizationReply<OrganizationTeamResponse>, ApiError> {
    let participation_id =
        WorkspaceParticipationId::from_uuid(canonical_uuid(&request.participation_id)?)
            .map_err(|_| ApiError::InvalidIdentity)?;
    let command = RemoveOrganizationTeamMemberCommand {
        request_id: canonical_uuid(&request.request_id)?,
        organization_id: organization_path(&organization)?,
        team_id: canonical_uuid(&team)?,
        expected_team_revision: request.expected_team_revision,
        participation_id,
        observed_at: observed_at()?,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(
                runtime.remove_organization_team_member(&command),
                |receipt| projection::team_response(runtime, &receipt),
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn retire_team(
    State(state): State<BackendState>,
    Path((organization, team)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<OrganizationTeamRetireRequest>,
) -> Result<OrganizationReply<OrganizationTeamResponse>, ApiError> {
    let command = RetireOrganizationTeamCommand {
        request_id: canonical_uuid(&request.request_id)?,
        organization_id: organization_path(&organization)?,
        team_id: canonical_uuid(&team)?,
        expected_team_revision: request.expected_team_revision,
        observed_at: observed_at()?,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(runtime.retire_organization_team(&command), |receipt| {
                projection::team_response(runtime, &receipt)
            })
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}
