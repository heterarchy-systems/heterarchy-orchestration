//! Operator-gated HTTP read endpoints for `G4` DAG-run convergence telemetry
//! and immutable `#seq` edge prompt lineage receipts.

use axum::{
    Extension, Json, Router,
    extract::{Path, State},
    routing::get,
};
use forge_domain::{AuthenticatedPrincipal, WorkspaceId};
use heterarchy_orchestration_operations::DagRunError;
use heterarchy_orchestration_runtime::DagRunDispatchError;

use crate::wire::dag_run::{DagRunConvergenceProjectionResponse, EdgeDispatchedPromptReceiptWire};
use crate::{ApiError, BackendState, canonical_uuid};

/// Register bearer-authenticated `G4` convergence & `#seq` prompt-receipt read routes.
pub(crate) fn routes() -> Router<BackendState> {
    Router::new()
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/convergence",
            get(get_dag_run_convergence),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/events/{event_seq}/prompt-receipt",
            get(get_dag_run_event_prompt_receipt),
        )
}

async fn get_dag_run_convergence(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<DagRunConvergenceProjectionResponse>, ApiError> {
    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    let workspace_id = WorkspaceId::from_uuid(canonical_uuid(&workspace_path)?);
    let dag_run_id = canonical_uuid(&run_path)?;
    let dispatcher = state.dag_run_dispatcher.clone();
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            Ok(dispatcher.load_convergence_projection(workspace_id, dag_run_id))
        })
        .await?;
    outcome
        .map(|projection| Json(DagRunConvergenceProjectionResponse::from(projection)))
        .map_err(map_convergence_dispatch_error)
}

async fn get_dag_run_event_prompt_receipt(
    State(state): State<BackendState>,
    Path((workspace_path, run_path, event_seq_path)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<Json<EdgeDispatchedPromptReceiptWire>, ApiError> {
    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    let workspace_id = WorkspaceId::from_uuid(canonical_uuid(&workspace_path)?);
    let dag_run_id = canonical_uuid(&run_path)?;
    let event_seq = event_seq_path
        .trim()
        .parse::<u64>()
        .ok()
        .filter(|&seq| seq > 0)
        .ok_or(ApiError::NotFound)?;
    let dispatcher = state.dag_run_dispatcher.clone();
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            Ok(dispatcher.load_edge_prompt_receipt(workspace_id, dag_run_id, event_seq))
        })
        .await?;
    outcome
        .map(|receipt| Json(EdgeDispatchedPromptReceiptWire::from(receipt)))
        .map_err(map_convergence_dispatch_error)
}

fn map_convergence_dispatch_error(error: DagRunDispatchError) -> ApiError {
    match error {
        DagRunDispatchError::DagRun(DagRunError::NotFound(_)) => ApiError::NotFound,
        DagRunDispatchError::Operations(ops_err) => ApiError::Runtime(ops_err.into()),
        _ => ApiError::Unavailable,
    }
}
