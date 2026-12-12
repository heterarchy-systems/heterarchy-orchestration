//! Workspace Situation Board (`B7`) HTTP route:
//! `GET /internal/v1/workspaces/{workspace_id}/situation-board`.
//!
//! Combines one catalog read snapshot with the Workspace's Discussion
//! sessions, failing closed on any storage, bound, or invariant error.

mod classify;
#[cfg(test)]
mod tests;
mod validate;

use axum::{
    Json, Router,
    extract::{Extension, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use forge_domain::AuthenticatedPrincipal;
use heterarchy_orchestration_operations::OperationsError;
use heterarchy_orchestration_runtime::RuntimeError;
use tracing::warn;

use super::{observed_at, workspace_path};
use crate::wire::situation_board::WorkspaceSituationBoardResponse;
use crate::{ApiError, BackendState, ErrorResponse};

pub(super) fn routes() -> Router<BackendState> {
    Router::new().route(
        "/internal/v1/workspaces/{workspace_id}/situation-board",
        get(workspace_situation_board),
    )
}

#[derive(Debug)]
enum SituationBoardError {
    Api(ApiError),
    Internal(&'static str),
}

impl IntoResponse for SituationBoardError {
    fn into_response(self) -> Response {
        match self {
            Self::Api(error) => error.into_response(),
            Self::Internal(message) => {
                warn!(message, "workspace situation board failed closed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorResponse {
                        code: "INTERNAL_ERROR",
                        message,
                        retryable: false,
                    }),
                )
                    .into_response()
            }
        }
    }
}

async fn workspace_situation_board(
    State(state): State<BackendState>,
    Path(workspace): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<WorkspaceSituationBoardResponse>, SituationBoardError> {
    let workspace_id = workspace_path(&workspace).map_err(SituationBoardError::Api)?;
    let now = observed_at().map_err(SituationBoardError::Api)?;
    let catalog_read = match state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.workspace_situation_board(workspace_id, now)
        })
        .await
    {
        Ok(read) => read,
        Err(ApiError::Runtime(RuntimeError::Persistence(error)))
            if matches!(error.as_ref(), OperationsError::Bounds(_)) =>
        {
            return Err(SituationBoardError::Internal(
                "The workspace situation board exceeded its active-item bound.",
            ));
        }
        Err(error) => return Err(SituationBoardError::Api(error)),
    };
    let workspace_id_str = workspace_id.into_uuid().to_string();
    let discussions = state
        .discussion_manager
        .board_discussions(
            workspace_id_str,
            heterarchy_orchestration_operations::situation_board::MAX_SITUATION_BOARD_ACTIVE_ITEMS
                .saturating_sub(catalog_read.active_catalog_count),
            classify::MAX_RECENT_COMPLETED_DISCUSSIONS,
        )
        .await
        .map_err(|_| SituationBoardError::Api(ApiError::Unavailable))?;
    let response = classify::build_response(&catalog_read, &discussions)
        .map_err(SituationBoardError::Internal)?;
    validate::validate_response(&response).map_err(SituationBoardError::Internal)?;
    Ok(Json(response))
}
