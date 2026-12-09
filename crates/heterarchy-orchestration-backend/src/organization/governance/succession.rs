//! Successor selection read of one Organization Team. Selections are opened,
//! run and decided by the system; this route only reads one with its
//! members, statements, judgments and governance turns.

use axum::{
    Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    routing::get,
};
use forge_domain::AuthenticatedPrincipal;

use super::super::{OrganizationReply, project, reply};
use super::{PREFIX, Scope, projection};
use crate::wire::organization_governance::OrganizationSuccessorSelectionReadResponse;
use crate::{ApiError, BackendState, canonical_uuid};

pub(super) fn routes() -> Router<BackendState> {
    Router::new().route(
        &format!("{PREFIX}/successor-selections/{{selection_id}}"),
        get(read),
    )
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
