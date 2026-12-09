//! Successor selection routes of one Organization Team. Selections are
//! opened, run and decided by the system (see `advance`); the owner
//! answers an OPEN owner decision, a recall review included; the read
//! shows one selection with its members, statements, judgments and
//! governance turns.

use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    routing::{get, post},
};
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_operations::organization::OrganizationError;
use heterarchy_orchestration_operations::organization::governance::{
    OwnerResolution, ResolveOwnerDecisionRequest,
};

use super::super::mission::trusted_now;
use super::super::{OrganizationReply, project, reply};
use super::{PREFIX, Scope, projection};
use crate::wire::organization_governance::{
    OrganizationOwnerDecisionResolveRequest, OrganizationOwnerDecisionResolveResponse,
    OrganizationSuccessorSelectionReadResponse,
};
use crate::{ApiError, BackendState, canonical_uuid};

pub(super) fn routes() -> Router<BackendState> {
    Router::new()
        .route(
            &format!("{PREFIX}/successor-selections/{{selection_id}}"),
            get(read),
        )
        .route(
            &format!("{PREFIX}/owner-decisions/{{decision_id}}/resolve"),
            post(resolve),
        )
}

async fn resolve(
    State(state): State<BackendState>,
    Path((organization, team, decision)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(body): Json<OrganizationOwnerDecisionResolveRequest>,
) -> Result<OrganizationReply<OrganizationOwnerDecisionResolveResponse>, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let decision_id = canonical_uuid(&decision)?;
    let request_id = canonical_uuid(&body.request_id)?;
    let Some(resolution) = OwnerResolution::parse(&body.resolution) else {
        return Ok(OrganizationReply::Rejected(
            OrganizationError::InvalidInput("owner decision resolution"),
        ));
    };
    let request = ResolveOwnerDecisionRequest {
        request_id,
        organization_id: scope.organization,
        team_id: scope.team,
        decision_id,
        resolution,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            project(
                runtime.resolve_owner_decision(&request, trusted_now),
                |receipt| {
                    Ok(OrganizationOwnerDecisionResolveResponse {
                        decision: projection::owner_decision_wire(&receipt.decision),
                        replayed: receipt.replayed,
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}

async fn read(
    State(state): State<BackendState>,
    Path((organization, team, selection)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<OrganizationReply<OrganizationSuccessorSelectionReadResponse>, ApiError> {
    let scope = Scope::new(&organization, &team)?;
    let selection_id = canonical_uuid(&selection)?;
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            project(
                runtime.organization_successor_selection(
                    scope.organization,
                    scope.team,
                    selection_id,
                ),
                |selection| {
                    Ok(OrganizationSuccessorSelectionReadResponse {
                        selection: projection::selection_wire(&selection),
                    })
                },
            )
        })
        .await?;
    Ok(reply(StatusCode::OK, outcome))
}
