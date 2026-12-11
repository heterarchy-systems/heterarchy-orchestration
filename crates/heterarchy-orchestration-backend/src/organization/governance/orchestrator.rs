//! Organization-level governance internal HTTP routes: the read of the
//! Orchestrator's governance, of one vote and of one selection round, the
//! owner's request for a vote, `advance`, and the owner's answer to an
//! OPEN Orchestrator decision.
//!
//! Local operator only. `orchestrator-recall/open` and `resolve` map one
//! body onto one Operations command executed in a single transaction with
//! the trusted server clock. Every read response is assembled from one
//! Operations read, with the Agent Profile names it names resolved at read
//! time. `advance` only runs the Organization's due driver steps after the
//! global signal scan; it carries no result and cannot create or alter an
//! act. Acts, turn claims, turn records and the signal scan are never
//! exposed. Malformed identities fail with `INVALID_IDENTITY`, unknown
//! enum labels with `INVALID_INPUT`, both before any catalog work.

pub(super) mod projection;

use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    routing::{get, post},
};
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_operations::organization::OrganizationError;
use heterarchy_orchestration_operations::organization::governance::{
    OpenOrchestratorRecallRequest, OrchestratorResolution, OrganizationOrchestratorGovernance,
    ResolveOrchestratorDecisionRequest,
};
use heterarchy_orchestration_runtime::{OrchestrationRuntime, RuntimeError};

use super::super::mission::{participation, trusted_now};
use super::super::{OrganizationReply, organization_path, project, reply};
use crate::org_governance_driver::advance_organization_tracked;
use crate::teams::scoped::resolve_profile_names;
use crate::wire::organization_governance::OrganizationGovernanceAdvanceRequest;
use crate::wire::organization_orchestrator::{
    OrchestratorAdvanceResponse, OrchestratorAdvanceWire, OrchestratorDecisionResolveRequest,
    OrchestratorDecisionResolveResponse, OrchestratorGovernanceResponse,
    OrchestratorMotionReadResponse, OrchestratorRecallOpenRequest, OrchestratorRecallOpenResponse,
    OrchestratorSelectionReadResponse,
};
use crate::{ApiError, BackendState, canonical_uuid};

const PREFIX: &str = "/internal/v1/organizations/{organization_id}/governance";

pub(super) fn routes() -> Router<BackendState> {
    let path = |suffix: &str| format!("{PREFIX}{suffix}");
    Router::new()
        .route(PREFIX, get(governance))
        .route(&path("/motions/{motion_id}"), get(motion))
        .route(&path("/selections/{selection_id}"), get(selection))
        .route(&path("/orchestrator-recall/open"), post(open_recall))
        .route(&path("/advance"), post(advance))
        .route(
            &path("/owner-decisions/{decision_id}/resolve"),
            post(resolve),
        )
}

/// The `GET …/governance` body of one read, with its profile names.
fn governance_body(
    runtime: &OrchestrationRuntime,
    governance: &OrganizationOrchestratorGovernance,
) -> Result<OrchestratorGovernanceResponse, RuntimeError> {
    let names = resolve_profile_names(runtime, projection::governance_profiles(governance))?;
    projection::governance_wire(governance, &names)
}

async fn governance(
    State(state): State<BackendState>,
    Path(organization): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrchestratorGovernanceResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_orchestrator_governance(organization_id),
                |governance| governance_body(runtime, &governance),
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn motion(
    State(state): State<BackendState>,
    Path((organization, motion)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrchestratorMotionReadResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let motion_id = canonical_uuid(&motion)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_orchestrator_motion(organization_id, motion_id),
                |motion| {
                    let mut profiles = Vec::new();
                    projection::motion_profiles(&motion, &mut profiles);
                    let names = resolve_profile_names(runtime, profiles)?;
                    Ok(OrchestratorMotionReadResponse {
                        motion: projection::motion_wire(&motion, &names),
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn selection(
    State(state): State<BackendState>,
    Path((organization, selection)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrchestratorSelectionReadResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let selection_id = canonical_uuid(&selection)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_orchestrator_selection(organization_id, selection_id),
                |selection| {
                    let mut profiles = Vec::new();
                    projection::selection_profiles(&selection, &mut profiles);
                    let names = resolve_profile_names(runtime, profiles)?;
                    Ok(OrchestratorSelectionReadResponse {
                        selection: projection::selection_wire(&selection, &names)?,
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn open_recall(
    State(state): State<BackendState>,
    Path(organization): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrchestratorRecallOpenRequest>,
) -> Result<OrganizationReply<OrchestratorRecallOpenResponse>, ApiError> {
    let request = OpenOrchestratorRecallRequest {
        request_id: canonical_uuid(&body.request_id)?,
        organization_id: organization_path(&organization)?,
        expected_seat_revision: body.expected_seat_revision,
        grounds: body.grounds,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(
                runtime.open_orchestrator_recall(&request, trusted_now),
                |receipt| {
                    Ok(OrchestratorRecallOpenResponse {
                        opened: projection::opened_wire(receipt.opened),
                        governance: governance_body(runtime, &receipt.governance)?,
                        replayed: receipt.replayed,
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::CREATED, outcome))
}

async fn resolve(
    State(state): State<BackendState>,
    Path((organization, decision)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrchestratorDecisionResolveRequest>,
) -> Result<OrganizationReply<OrchestratorDecisionResolveResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let decision_id = canonical_uuid(&decision)?;
    let request_id = canonical_uuid(&body.request_id)?;
    let participation_id = body
        .participation_id
        .as_deref()
        .map(participation)
        .transpose()?;
    let Some(resolution) = OrchestratorResolution::parse(&body.resolution) else {
        return Ok(OrganizationReply::Rejected(
            OrganizationError::InvalidInput("owner decision resolution"),
        ));
    };
    let request = ResolveOrchestratorDecisionRequest {
        request_id,
        organization_id,
        decision_id,
        resolution,
        participation_id,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(
                runtime.resolve_orchestrator_decision(&request, trusted_now),
                |receipt| {
                    let mut profiles = Vec::new();
                    projection::decision_profiles(&receipt.decision, &mut profiles);
                    let names = resolve_profile_names(runtime, profiles)?;
                    Ok(OrchestratorDecisionResolveResponse {
                        decision: projection::decision_wire(&receipt.decision, &names)?,
                        replayed: receipt.replayed,
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

/// Run the Organization's due steps now: the global signal scan, then its
/// Orchestrator steps. The response carries what they did and the
/// governance read after them.
async fn advance(
    State(state): State<BackendState>,
    Path(organization): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationGovernanceAdvanceRequest>,
) -> Result<OrganizationReply<OrchestratorAdvanceResponse>, ApiError> {
    let organization_id = organization_path(&organization)?;
    let request_id = canonical_uuid(&body.request_id)?;
    state.run_operator_mutation(principal, |_| Ok(())).await?;
    let advanced = match advance_organization_tracked(&state, organization_id).await? {
        Ok(advanced) => advanced,
        Err(error) => return Ok(OrganizationReply::Rejected(error)),
    };
    let outcome = state
        .run_catalog(move |runtime| {
            project(
                runtime.organization_orchestrator_governance(organization_id),
                |governance| {
                    Ok(OrchestratorAdvanceResponse {
                        advance: OrchestratorAdvanceWire {
                            request_id,
                            opened: advanced.opened.map(projection::opened_wire),
                            launched_turn_ids: advanced.launched,
                            skipped_turn_ids: advanced.skipped,
                            decided: advanced.decided.map(projection::decided_wire),
                            seated: advanced.seated.map(projection::seated_wire),
                        },
                        governance: governance_body(runtime, &governance)?,
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}
