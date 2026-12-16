//! Operator-gated Axum HTTP routes for 2-tier Organization collaboration sessions.
//!
//! Exposes:
//! - `POST /v1/organizations/{organization_id}/collaborations/launch`
//! - `GET  /v1/organizations/{organization_id}/collaborations`
//! - `GET  /v1/organizations/{organization_id}/collaborations/{collab_session_id}`

pub(crate) mod driver;
#[cfg(test)]
mod tests;

use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use forge_domain::{AuthenticatedPrincipal, WorkspaceId};
use heterarchy_orchestration_operations::organization::{
    OrganizationError, OrganizationId, OrganizationState,
};
use heterarchy_orchestration_operations::organization_collab::{
    AppendOrganizationCollabPacketCommand, CreateOrganizationCollabSessionCommand,
    DEFAULT_MAX_PEER_REJECTION_ROUNDS, DEFAULT_ORG_COLLAB_LIST_LIMIT, MAX_ORG_COLLAB_BODY_BYTES,
    MAX_ORG_COLLAB_LIST_LIMIT, MAX_ORG_COLLAB_TITLE_BYTES, MAX_PEER_REJECTION_ROUNDS,
    OrganizationCollabError, OrganizationCollabPacketKind, OrganizationCollabUnitKind,
};
use heterarchy_orchestration_runtime::RuntimeError;
use heterarchy_orchestration_runtime::dag_run_autonomous::clamp_utf8_text;
use serde::Serialize;
use uuid::Uuid;

use crate::dag_run_http::{parse_launch_mcp_servers, parse_launch_worktree};
use crate::wire::dag_run::{DagRunErrorResponse, MAX_DAG_RUN_HTTP_BODY_BYTES};
use crate::wire::organization_collab::{
    LaunchOrganizationCollabRequest, ListOrganizationCollabsQuery,
    OrganizationCollabInspectionResponse, OrganizationCollabListResponse,
    OrganizationCollabSessionWire,
};
use crate::{ApiError, BackendState, canonical_uuid, current_timestamp_millis};

use driver::{
    CollabDriverLaunchPlan, TeamSelectionError, resolve_default_coordinator_spec,
    run_collab_session_driver, select_participating_teams,
};

const DEFAULT_COLLAB_TITLE: &str = "Organization Collaboration";

/// Register operator-gated 2-tier Organization collaboration HTTP routes.
pub(crate) fn routes() -> Router<BackendState> {
    Router::new()
        .route(
            "/v1/organizations/{organization_id}/collaborations/launch",
            post(launch_organization_collab),
        )
        .route(
            "/v1/organizations/{organization_id}/collaborations",
            get(list_organization_collabs),
        )
        .route(
            "/v1/organizations/{organization_id}/collaborations/{collab_session_id}",
            get(get_organization_collab_inspection),
        )
        .layer(DefaultBodyLimit::max(MAX_DAG_RUN_HTTP_BODY_BYTES))
}

pub(crate) enum CollabReply<T> {
    Success(StatusCode, T),
    DomainRejected(StatusCode, DagRunErrorResponse),
}

impl<T: Serialize> IntoResponse for CollabReply<T> {
    fn into_response(self) -> Response {
        match self {
            Self::Success(status, payload) => (status, Json(payload)).into_response(),
            Self::DomainRejected(status, err) => (status, Json(err)).into_response(),
        }
    }
}

fn reject<T>(status: StatusCode, code: &'static str, message: impl Into<String>) -> CollabReply<T> {
    CollabReply::DomainRejected(status, DagRunErrorResponse::permanent(code, message))
}

fn map_collab_error<T>(error: OrganizationCollabError) -> Result<CollabReply<T>, ApiError> {
    match error {
        OrganizationCollabError::InvalidInput(label) => Ok(reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
            format!("invalid organization collaboration input: {label}"),
        )),
        OrganizationCollabError::OrganizationNotFound => Ok(reject(
            StatusCode::NOT_FOUND,
            "ORGANIZATION_NOT_FOUND",
            "The native Organization does not exist or is not active.",
        )),
        OrganizationCollabError::ProjectMismatch => Ok(reject(
            StatusCode::CONFLICT,
            "ORGANIZATION_PROJECT_MISMATCH",
            "The native Organization is not linked to the requested Workspace.",
        )),
        OrganizationCollabError::SessionNotFound | OrganizationCollabError::TeamRunNotFound => {
            Err(ApiError::NotFound)
        }
        OrganizationCollabError::RequestIdReused => Ok(reject(
            StatusCode::CONFLICT,
            "REQUEST_ID_REUSED",
            "The request id was already used with a different collaboration payload.",
        )),
        OrganizationCollabError::InvalidStateTransition(reason) => Ok(reject(
            StatusCode::CONFLICT,
            "INVALID_STATE_TRANSITION",
            reason,
        )),
        OrganizationCollabError::UnstaffedTeamDagRun => Ok(reject(
            StatusCode::CONFLICT,
            "UNSTAFFED_TEAM_DAG_RUN",
            "The child DAG run is not bound to this Organization and Team in ops_org_dag_run_staffing.",
        )),
        OrganizationCollabError::DelegationNotAuthorized => Ok(reject(
            StatusCode::FORBIDDEN,
            "DELEGATION_NOT_AUTHORIZED",
            "ceoFullDelegation is disabled; delegated decision sign-off is forbidden.",
        )),
        OrganizationCollabError::OutsideWorkspaceSandbox => Ok(reject(
            StatusCode::CONFLICT,
            "OUTSIDE_WORKSPACE_SANDBOX",
            "Delegated decision exceeds configured workspace sandbox permissions.",
        )),
        OrganizationCollabError::Operations(ops) => Err(ApiError::Runtime(RuntimeError::from(ops))),
    }
}

fn map_team_selection_error<T>(error: TeamSelectionError) -> CollabReply<T> {
    match error {
        TeamSelectionError::TeamNotFound(id) => reject(
            StatusCode::NOT_FOUND,
            "TEAM_NOT_FOUND",
            format!("Team {id} does not belong to this Organization."),
        ),
        TeamSelectionError::TeamNotActive(id) => reject(
            StatusCode::CONFLICT,
            "TEAM_NOT_ACTIVE",
            format!("Team {id} is retired and cannot participate in collaboration."),
        ),
        TeamSelectionError::TeamEmpty(id) => reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "TEAM_EMPTY",
            format!("Team {id} has no joined active members."),
        ),
        TeamSelectionError::DuplicateTeam(id) => reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "DUPLICATE_TEAM_ID",
            format!("Duplicate teamId {id} in teamIds."),
        ),
        TeamSelectionError::NoEligibleTeams => reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "NO_ELIGIBLE_TEAMS",
            "The Organization has no active staffed Teams available for collaboration.",
        ),
        TeamSelectionError::TooManyTeams => reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "TOO_MANY_TEAMS",
            "Selected team count exceeds the collaboration session bound.",
        ),
    }
}

fn authorize_org_scope(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    org_path: &str,
) -> Result<OrganizationId, ApiError> {
    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    let uuid = canonical_uuid(org_path)?;
    OrganizationId::from_uuid(uuid).map_err(|_| ApiError::InvalidIdentity)
}

fn derive_collab_title(raw_title: Option<&str>, prompt: &str) -> String {
    if let Some(explicit) = raw_title.map(str::trim).filter(|s| !s.is_empty()) {
        return clamp_utf8_text(explicit, MAX_ORG_COLLAB_TITLE_BYTES);
    }
    let first_line = prompt
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or(DEFAULT_COLLAB_TITLE);
    clamp_utf8_text(first_line, 96)
}

fn resolve_base_worktree_path(
    explicit_path: Option<&str>,
    workspace_root_uri: Option<&str>,
    fallback_root: &std::path::Path,
) -> String {
    if let Some(explicit) = explicit_path.map(str::trim).filter(|s| !s.is_empty()) {
        return explicit.to_owned();
    }
    if let Some(uri) = workspace_root_uri {
        let stripped = uri.strip_prefix("file://").unwrap_or(uri).trim();
        if stripped.starts_with('/') {
            return stripped.to_owned();
        }
    }
    fallback_root.to_string_lossy().into_owned()
}

#[allow(clippy::too_many_lines)]
async fn launch_organization_collab(
    State(state): State<BackendState>,
    Path(org_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<LaunchOrganizationCollabRequest>,
) -> Result<CollabReply<OrganizationCollabInspectionResponse>, ApiError> {
    let organization_id = authorize_org_scope(&state, principal, &org_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let workspace_id = WorkspaceId::from_uuid(canonical_uuid(&request.workspace_id)?);
    let prompt = request.prompt.trim().to_owned();
    if prompt.is_empty() || prompt.len() > MAX_ORG_COLLAB_BODY_BYTES {
        return Ok(reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
            "prompt must be non-empty and within 64 KiB.",
        ));
    }
    let max_peer_rejection_rounds = request
        .max_peer_rejection_rounds
        .unwrap_or(DEFAULT_MAX_PEER_REJECTION_ROUNDS);
    if max_peer_rejection_rounds > MAX_PEER_REJECTION_ROUNDS {
        return Ok(reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
            format!("maxPeerRejectionRounds must be between 0 and {MAX_PEER_REJECTION_ROUNDS}."),
        ));
    }
    let mut requested_team_ids = Vec::with_capacity(request.team_ids.len());
    for raw_team_id in &request.team_ids {
        requested_team_ids.push(canonical_uuid(raw_team_id)?);
    }

    let resolver = state.process_runner.current_resolver().unwrap_or_default();
    if let Err(reason) =
        parse_launch_mcp_servers(&request.mcp_servers, resolver.excluded_build_root())
    {
        return Ok(reject(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_MCP_SERVERS",
            reason,
        ));
    }
    if let Some(raw_worktree) = request
        .default_worktree_path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        && let Err(rejected) = parse_launch_worktree(raw_worktree)?
    {
        return Ok(CollabReply::DomainRejected(StatusCode::CONFLICT, rejected));
    }

    let title = derive_collab_title(request.title.as_deref(), &prompt);
    let ceo_full_delegation = request.ceo_full_delegation;
    let explicit_worktree = request.default_worktree_path.clone();
    let allow_workspace_write = request
        .permissions
        .as_ref()
        .is_some_and(|perms| perms.allow_workspace_write);
    let created_at_ms = current_timestamp_millis()?;

    let bootstrap = state
        .run_operator_mutation(principal, move |runtime| {
            runtime.require_operator(principal)?;
            let ledger = match runtime.organization_ledger(organization_id)? {
                Ok(ledger) => ledger,
                Err(OrganizationError::OrganizationNotFound) => {
                    return Ok(Err(BootstrapRejection::Collab(
                        OrganizationCollabError::OrganizationNotFound,
                    )));
                }
                Err(other) => {
                    return Ok(Err(BootstrapRejection::Org(other)));
                }
            };
            if ledger.organization.state() != OrganizationState::Active {
                return Ok(Err(BootstrapRejection::Collab(
                    OrganizationCollabError::OrganizationNotFound,
                )));
            }
            match ledger.organization.workspace_id() {
                None => {
                    return Ok(Err(BootstrapRejection::Collab(
                        OrganizationCollabError::OrganizationNotFound,
                    )));
                }
                Some(linked) if linked != workspace_id => {
                    return Ok(Err(BootstrapRejection::Collab(
                        OrganizationCollabError::ProjectMismatch,
                    )));
                }
                Some(_) => {}
            }

            let (selection_mode, selected_teams) =
                match select_participating_teams(&ledger, &requested_team_ids, &title, &prompt) {
                    Ok(pair) => pair,
                    Err(err) => return Ok(Err(BootstrapRejection::Team(err))),
                };

            let workspace_root_uri = runtime
                .list_active_workspace_scopes()
                .ok()
                .and_then(|scopes| {
                    scopes
                        .into_iter()
                        .find(|record| record.scope().workspace_id() == workspace_id.into_uuid())
                        .map(|record| record.scope().locator().to_owned())
                });
            let base_worktree_path = resolve_base_worktree_path(
                explicit_worktree.as_deref(),
                workspace_root_uri.as_deref(),
                runtime.data_root(),
            );
            if allow_workspace_write && !std::path::Path::new(&base_worktree_path).is_dir() {
                return Ok(Err(BootstrapRejection::InvalidWorktreePath));
            }

            let (
                orchestrator_display_name,
                default_coordinator_provider,
                default_coordinator_model_id,
                default_coordinator_effect,
            ) = resolve_default_coordinator_spec(runtime, &ledger);

            let selected_team_ids: Vec<Uuid> =
                selected_teams.iter().map(|team| team.team_id).collect();
            let create_cmd = CreateOrganizationCollabSessionCommand {
                collab_session_id: Uuid::now_v7(),
                organization_id,
                workspace_id,
                request_id,
                title: title.clone(),
                prompt: prompt.clone(),
                selection_mode,
                selected_team_ids,
                ceo_full_delegation,
                max_peer_rejection_rounds,
                created_at_ms,
            };

            let handle = runtime.operations_catalog();
            let mut guard = handle
                .lock()
                .map_err(|_| RuntimeError::Io(std::io::Error::other("catalog lock")))?;
            let receipt = match guard.create_org_collab_session(&create_cmd) {
                Ok(receipt) => receipt,
                Err(err) => return Ok(Err(BootstrapRejection::Collab(err))),
            };

            if !receipt.replayed {
                // Record initial CEO_DISPATCH packet(s) from Orchestrator to the initial
                // assigned team so the Organization Round Table immediately reflects the dispatch.
                if let Some(first_team) = selected_teams.first() {
                    let dispatch_summary = clamp_utf8_text(
                        &format!("CEO dispatched \"{title}\" to {}", first_team.team_name),
                        2_048,
                    );
                    let dispatch_body = clamp_utf8_text(
                        &format!(
                            "Selection mode: `{}` | Teams enrolled: {} | Explicit CEO full delegation: `{}`\n\n{}",
                            selection_mode.as_str(),
                            selected_teams
                                .iter()
                                .map(|team| team.team_name.as_str())
                                .collect::<Vec<_>>()
                                .join(" -> "),
                            ceo_full_delegation,
                            prompt
                        ),
                        MAX_ORG_COLLAB_BODY_BYTES,
                    );
                    if let Err(err) =
                        guard.append_org_collab_packet(&AppendOrganizationCollabPacketCommand {
                            packet_id: Uuid::now_v7(),
                            collab_session_id: receipt.session.collab_session_id,
                            packet_kind: OrganizationCollabPacketKind::CeoDispatch,
                            source_dag_run_id: None,
                            from_unit_kind: OrganizationCollabUnitKind::Orchestrator,
                            from_team_id: None,
                            from_display_name: orchestrator_display_name.clone(),
                            to_unit_kind: OrganizationCollabUnitKind::Team,
                            to_team_id: Some(first_team.team_id),
                            to_display_name: first_team.team_name.clone(),
                            summary: dispatch_summary,
                            body_markdown: dispatch_body,
                            decision_request: None,
                            risk_and_status: None,
                            acceptance_criteria: Vec::new(),
                            worktree_snapshot_oid: None,
                            created_at_ms,
                        })
                    {
                        return Ok(Err(BootstrapRejection::Collab(err)));
                    }
                }
            }

            let inspection = guard
                .get_org_collab_inspection(organization_id, receipt.session.collab_session_id)
                .map_err(RuntimeError::from)?
                .ok_or_else(|| {
                    RuntimeError::Io(std::io::Error::other("collab inspection missing"))
                })?;

            Ok(Ok(BootstrapOutcome {
                replayed: receipt.replayed,
                inspection,
                plan: CollabDriverLaunchPlan {
                    principal,
                    organization_id,
                    workspace_id,
                    collab_session_id: receipt.session.collab_session_id,
                    title,
                    prompt,
                    orchestrator_display_name,
                    default_coordinator_provider,
                    default_coordinator_model_id,
                    default_coordinator_effect,
                    selected_teams,
                    max_peer_rejection_rounds,
                    permissions: request.permissions,
                    base_worktree_path,
                    mcp_servers: request.mcp_servers,
                },
            }))
        })
        .await?;

    let outcome = match bootstrap {
        Ok(outcome) => outcome,
        Err(BootstrapRejection::Collab(err)) => return map_collab_error(err),
        Err(BootstrapRejection::Team(err)) => return Ok(map_team_selection_error(err)),
        Err(BootstrapRejection::Org(err)) => {
            let (status, code, message) = crate::organization::error_parts(&err);
            return Ok(reject(status, code, message));
        }
        Err(BootstrapRejection::InvalidWorktreePath) => {
            return Ok(reject(
                StatusCode::CONFLICT,
                "INVALID_WORKTREE_PATH",
                "Workspace write permissions require an existing local worktree directory.",
            ));
        }
    };

    if !outcome.replayed {
        let driver_state = state.clone();
        let driver_plan = outcome.plan;
        let _ = state.org_collab_drivers.spawn_session(
            driver_plan.collab_session_id,
            move |stop| async move {
                Box::pin(run_collab_session_driver(driver_state, driver_plan, stop)).await;
            },
        )?;
    }

    let status = if outcome.replayed {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    Ok(CollabReply::Success(
        status,
        OrganizationCollabInspectionResponse::from(&outcome.inspection),
    ))
}

enum BootstrapRejection {
    Collab(OrganizationCollabError),
    Team(TeamSelectionError),
    Org(OrganizationError),
    InvalidWorktreePath,
}

struct BootstrapOutcome {
    replayed: bool,
    inspection:
        heterarchy_orchestration_operations::organization_collab::OrganizationCollabInspection,
    plan: CollabDriverLaunchPlan,
}

async fn list_organization_collabs(
    State(state): State<BackendState>,
    Path(org_path): Path<String>,
    Query(query): Query<ListOrganizationCollabsQuery>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<CollabReply<OrganizationCollabListResponse>, ApiError> {
    let organization_id = authorize_org_scope(&state, principal, &org_path)?;
    let limit = query
        .limit
        .unwrap_or(DEFAULT_ORG_COLLAB_LIST_LIMIT)
        .clamp(1, MAX_ORG_COLLAB_LIST_LIMIT);

    let sessions = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            match runtime.organization_ledger(organization_id)? {
                Ok(_) => {}
                Err(OrganizationError::OrganizationNotFound) => return Ok(None),
                Err(other) => {
                    return Err(RuntimeError::Io(std::io::Error::other(other.to_string())));
                }
            }
            let handle = runtime.operations_catalog();
            let guard = handle
                .lock()
                .map_err(|_| RuntimeError::Io(std::io::Error::other("catalog lock")))?;
            let list = guard
                .list_org_collab_sessions(organization_id, limit)
                .map_err(RuntimeError::from)?;
            Ok(Some(list))
        })
        .await?;

    let Some(sessions) = sessions else {
        return Ok(reject(
            StatusCode::NOT_FOUND,
            "ORGANIZATION_NOT_FOUND",
            "The native Organization does not exist.",
        ));
    };

    Ok(CollabReply::Success(
        StatusCode::OK,
        OrganizationCollabListResponse {
            sessions: sessions
                .iter()
                .map(OrganizationCollabSessionWire::from)
                .collect(),
        },
    ))
}

async fn get_organization_collab_inspection(
    State(state): State<BackendState>,
    Path((org_path, session_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<CollabReply<OrganizationCollabInspectionResponse>, ApiError> {
    let organization_id = authorize_org_scope(&state, principal, &org_path)?;
    let collab_session_id = canonical_uuid(&session_path)?;

    let inspection = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let handle = runtime.operations_catalog();
            let guard = handle
                .lock()
                .map_err(|_| RuntimeError::Io(std::io::Error::other("catalog lock")))?;
            guard
                .get_org_collab_inspection(organization_id, collab_session_id)
                .map_err(RuntimeError::from)
        })
        .await?;

    let Some(inspection) = inspection else {
        return Err(ApiError::NotFound);
    };

    Ok(CollabReply::Success(
        StatusCode::OK,
        OrganizationCollabInspectionResponse::from(&inspection),
    ))
}
