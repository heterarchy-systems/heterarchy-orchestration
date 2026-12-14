//! East-West `Orchestration <-> Forge` DAG-run HTTP bridge handlers:
//! Forge-isolated member turn dispatch, 3-way candidate convergence (`forge-converge`),
//! quorum-fenced atomic settlement (`forge-settle`), and bounded autonomy outbox
//! synchronization (`DAG_SETTLED_KIND = 5` and `DAG_RUN_SETTLED_KIND = 6`).

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use forge_domain::{AuthenticatedPrincipal, DagRunMemberId, WorkspaceId};
use forge_wire::{DagRunConvergenceCandidate, MAX_DAG_RUN_CONVERGENCE_CANDIDATES};
use heterarchy_orchestration_operations::{
    DagRunError, DagRunMemberRecord, DagRunMemberState, DagRunRecord, DagRunRoleKind, DagRunState,
    SettleDagRunCommand,
};
use heterarchy_orchestration_runtime::{
    DagRunDispatchError, DagRunDispatchTurnRequest, DagRunDispatchedTurnOutcome, RuntimeError,
};
use uuid::Uuid;

use super::authorize_run_scope;
use super::authorize_workspace_scope;
use super::error_mapping::{DagRunReply, map_dag_run_dispatch_error, map_dag_run_error};
use super::projections::{
    ParsedConvergenceInput, enrich_dispatch_turn_response, execute_converge_dag_run,
    is_readonly_coordinator_only_baseline_run,
};
use crate::coordinator_authority::{
    CoordinatorAuthorityError, ForgeAutonomyOutboxPageInput, ForgeDagRunCaptureInput,
    ForgeDagRunConvergeBridgeOutcome, ForgeDagRunConvergeInput, ForgeDagRunProvisionInput,
    ForgeDagRunPurgeInput, ForgeDagRunSettleInput,
};
use crate::effect_fact_http::apply_autonomy_outbox_page;
use crate::realtime::RealtimeEventKind;
use crate::wire::dag_run::{
    DagRunConvergenceGateWire, DagRunConvergenceTarget, DagRunErrorResponse, DagRunWire,
    DispatchDagRunTurnRequest, DispatchDagRunTurnResponse, ForgeConvergeDagRunRequest,
    ForgeConvergeDagRunResponse, ForgeSettleDagRunRequest, ForgeSettleDagRunResponse,
    SyncAutonomyOutboxRequest, SyncAutonomyOutboxResponse,
};
use crate::{ApiError, BackendState, canonical_uuid, current_timestamp_millis};

const DEFAULT_OUTBOX_SYNC_LIMIT: u32 = 32;
const MAX_OUTBOX_SYNC_LIMIT: u32 = 64;

/// Return `Some(forge_session_id)` when a wire turn dispatch request opts into
/// East-West Forge workspace isolation and snapshot capture.
#[must_use]
pub(super) fn should_use_forge_bridge(request: &DispatchDagRunTurnRequest) -> Option<&str> {
    request
        .forge_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Map a [`CoordinatorAuthorityError`] onto the fail-closed DAG-run HTTP boundary.
pub(super) fn map_coordinator_bridge_error<T>(
    error: CoordinatorAuthorityError,
) -> Result<DagRunReply<T>, ApiError> {
    match error {
        CoordinatorAuthorityError::Denied => Ok(DagRunReply::DomainRejected(
            StatusCode::FORBIDDEN,
            DagRunErrorResponse::permanent(
                "FORGE_BRIDGE_DENIED",
                "Forge rejected DAG-run operation authorization",
            ),
        )),
        CoordinatorAuthorityError::Stale => Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "FORGE_BRIDGE_CONFLICT",
                "Forge rejected stale or conflicting DAG-run state",
            ),
        )),
        CoordinatorAuthorityError::Unavailable => Err(ApiError::Unavailable),
    }
}

/// Supervise one Forge-backed DAG-run member turn:
/// 1. Verify open Orchestration session and load `(run, member)` metadata.
/// 2. Provision the member's isolated Forge workspace (`Inherit`, `Share`, or `Branch`)
///    and bind the member's durable `worktree_path` when not yet attached.
/// 3. Run `DagRunRuntimeDispatcher` with a clean-exit hook that captures the member's
///    Forge Git snapshot (`dag_run_member_capture`) into `last_output_commit_oid` /
///    `last_output_tree_blake3`.
pub(crate) async fn dispatch_turn_with_forge_session_raw(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    dispatch_request: DagRunDispatchTurnRequest,
    session_id: Uuid,
) -> Result<Result<DagRunDispatchedTurnOutcome, DagRunReply<DispatchDagRunTurnResponse>>, ApiError>
{
    dispatch_turn_with_forge_session_raw_with_failover(
        state,
        principal,
        dispatch_request,
        session_id,
        None,
    )
    .await
}

#[allow(clippy::too_many_lines)]
pub(crate) async fn dispatch_turn_with_forge_session_raw_with_failover(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    mut dispatch_request: DagRunDispatchTurnRequest,
    session_id: Uuid,
    auto_failover: Option<heterarchy_orchestration_runtime::AutoFailoverPolicy>,
) -> Result<Result<DagRunDispatchedTurnOutcome, DagRunReply<DispatchDagRunTurnResponse>>, ApiError>
{
    let workspace_id = dispatch_request.workspace_id;
    let workspace_uuid = workspace_id.into_uuid();
    let dag_run_id = dispatch_request.dag_run_id;
    let member_id = dispatch_request.member_id;

    let loaded = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snapshot = match runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => return Ok(Ok(None)),
                Err(err) => return Ok(Err(err)),
            };
            let Some(member) = snapshot
                .members()
                .iter()
                .find(|m| m.member_id() == member_id)
                .cloned()
            else {
                return Ok(Ok(None));
            };
            Ok(Ok(Some((snapshot.run().clone(), member))))
        })
        .await?;
    let (run, member) = match loaded {
        Ok(Some(pair)) => pair,
        Ok(None) => return Err(ApiError::NotFound),
        Err(err) => return map_dag_run_error(err).map(Err),
    };
    if run.state().is_terminal() {
        return Ok(Err(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_STATE_TRANSITION",
                format!(
                    "cannot dispatch turn on terminal DAG run in state {}",
                    run.state().as_str()
                ),
            ),
        )));
    }

    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    let candidate_commit_oid = (member.role_kind() == DagRunRoleKind::Verifier)
        .then(|| {
            run.converged_commit_oid()
                .map(|oid| oid.as_str().to_owned())
        })
        .flatten();
    let observed_at_ms = current_timestamp_millis()?;
    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let provisioned = match authority
        .dag_run_workspace_provision(
            ForgeDagRunProvisionInput {
                workspace_id: workspace_uuid,
                session_id,
                principal,
                dag_run_id,
                member_id,
                mode: member.workspace_mode(),
                candidate_commit_oid,
                observed_at_ms,
            },
            permit,
        )
        .await
    {
        Ok(prov) => prov,
        Err(err) => return map_coordinator_bridge_error(err).map(Err),
    };

    if let Some(existing_wt) = member.worktree_path()
        && existing_wt != &provisioned.worktree
    {
        return Ok(Err(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_WORKTREE_PATH",
                "DAG-run member worktree path conflicts with Forge provisioned worktree",
            ),
        )));
    }
    dispatch_request.default_worktree = provisioned.worktree;

    let slots = Arc::clone(&state.forge_query_slots);
    let dispatched = state
        .run_dag_run_dispatch_with_options(
            principal,
            dispatch_request,
            auto_failover,
            move |req, _snapshot| {
                let authority = authority.clone();
                let slots = slots;
                let ws_uuid = req.workspace_id.into_uuid();
                let run_id = req.dag_run_id;
                let mem_id = req.member_id;
                async move {
                    let captured_at_ms = current_timestamp_millis()
                        .map_err(|_| DagRunDispatchError::ForgeBridge("unavailable"))?;
                    let permit = slots
                        .acquire_owned()
                        .await
                        .map_err(|_| DagRunDispatchError::ForgeBridge("unavailable"))?;
                    authority
                        .dag_run_member_capture(
                            ForgeDagRunCaptureInput {
                                workspace_id: ws_uuid,
                                session_id,
                                principal,
                                dag_run_id: run_id,
                                member_id: mem_id,
                                captured_at_ms,
                            },
                            permit,
                        )
                        .await
                        .map(Some)
                        .map_err(map_bridge_to_dispatch_error)
                }
            },
        )
        .await?;

    match dispatched {
        Ok(outcome) => Ok(Ok(outcome)),
        Err(err) => map_dag_run_dispatch_error(err).map(Err),
    }
}

/// Wire HTTP wrapper around [`dispatch_turn_with_forge_session_raw`].
pub(super) async fn dispatch_with_forge_session(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    dispatch_request: DagRunDispatchTurnRequest,
    raw_session_id: &str,
) -> Result<DagRunReply<DispatchDagRunTurnResponse>, ApiError> {
    let session_id = canonical_uuid(raw_session_id)?;
    match dispatch_turn_with_forge_session_raw(state, principal, dispatch_request, session_id)
        .await?
    {
        Ok(outcome) => Ok(DagRunReply::Success(
            StatusCode::OK,
            enrich_dispatch_turn_response(state, &outcome).await?,
        )),
        Err(rejected) => Ok(rejected),
    }
}

/// `POST /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/forge-converge`:
/// Converges ordered captured DAG-run member outputs via Forge 3-way merge and transitions
/// the run to `CandidateReady` (or `Settled` when `!stage_candidate_only` and quorum is met).
#[allow(clippy::too_many_lines)]
pub(super) async fn forge_converge_dag_run(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ForgeConvergeDagRunRequest>,
) -> Result<DagRunReply<ForgeConvergeDagRunResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let session_id = canonical_uuid(&request.session_id)?;
    let explicit_ids = request
        .candidate_member_ids
        .iter()
        .map(|raw| canonical_uuid(raw))
        .collect::<Result<Vec<_>, _>>()?;

    let snapshot_loaded = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.get_dag_run_snapshot(workspace_id, dag_run_id)
        })
        .await?;
    let snapshot = match snapshot_loaded {
        Ok(Some(snap)) => snap,
        Ok(None) => return Err(ApiError::NotFound),
        Err(err) => return map_dag_run_error(err),
    };
    let run = snapshot.run();
    if matches!(run.state(), DagRunState::Aborted | DagRunState::Settled) {
        return Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_STATE_TRANSITION",
                format!(
                    "cannot forge-converge DAG run in terminal state {}",
                    run.state().as_str()
                ),
            ),
        ));
    }

    let candidates = match select_convergence_candidates(snapshot.members(), &explicit_ids)? {
        Ok(list) => list,
        Err(rejected) => return Ok(rejected),
    };

    let observed_at_ms = current_timestamp_millis()?;
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let ws_uuid = workspace_id.into_uuid();
    let forge_outcome = match authority
        .dag_run_converge(
            ForgeDagRunConvergeInput {
                workspace_id: ws_uuid,
                session_id,
                principal,
                dag_run_id,
                candidates,
                observed_at_ms,
            },
            permit,
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(err) => return map_coordinator_bridge_error(err),
    };

    let (converged_commit_oid, converged_tree_blake3, converged_diff_digest, changed_files) =
        match forge_outcome {
            ForgeDagRunConvergeBridgeOutcome::Converged {
                converged_commit_oid,
                converged_tree_blake3,
                converged_diff_digest,
                changed_files,
            } => (
                converged_commit_oid,
                converged_tree_blake3,
                converged_diff_digest,
                changed_files,
            ),
            ForgeDagRunConvergeBridgeOutcome::Conflict {
                conflicting_member_id,
                conflicting_paths,
            } => {
                return Ok(DagRunReply::DomainRejected(
                    StatusCode::CONFLICT,
                    DagRunErrorResponse::permanent(
                        "DAG_RUN_MERGE_CONFLICT",
                        format!(
                            "DAG_RUN_MERGE_CONFLICT on member {conflicting_member_id}: {}",
                            conflicting_paths.join(", ")
                        ),
                    ),
                ));
            }
        };

    let input = ParsedConvergenceInput {
        request_id,
        workspace_id,
        dag_run_id,
        converged_commit_oid,
        converged_tree_blake3,
        converged_diff_digest,
        target: Some(if request.stage_candidate_only {
            DagRunConvergenceTarget::CandidateReady
        } else {
            DagRunConvergenceTarget::Settled
        }),
        stage_candidate_only: request.stage_candidate_only,
        observed_at_ms,
    };
    let publisher = state.clone();
    let recorded = state
        .run_operator_mutation(principal, move |runtime| {
            let converged = execute_converge_dag_run(runtime, &input)?;
            if let Ok((ref updated_run, _, _)) = converged
                && !updated_run.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunChanged,
                    updated_run.dag_run_id(),
                    updated_run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(converged)
        })
        .await?;

    match recorded {
        Ok((updated_run, _settled, gate)) => Ok(DagRunReply::Success(
            StatusCode::OK,
            ForgeConvergeDagRunResponse {
                run: DagRunWire::from(&updated_run),
                changed_files,
                gate: gate.as_ref().map(DagRunConvergenceGateWire::from),
            },
        )),
        Err(err) => map_dag_run_error(err),
    }
}

/// `POST /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/forge-settle`:
/// Verifies the adversarial `Verifier` quorum gate and the run acceptance criteria before
/// calling Forge `dag_run_settle`,
/// settles the run durably in Orchestration, optionally syncs `DAG_RUN_SETTLED_KIND = 6`
/// from Forge's outbox, and optionally purges ephemeral DAG-run worktrees.
#[allow(clippy::too_many_lines)]
pub(super) async fn forge_settle_dag_run(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ForgeSettleDagRunRequest>,
) -> Result<DagRunReply<ForgeSettleDagRunResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let session_id = canonical_uuid(&request.session_id)?;
    let activity_id = request
        .activity_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    let coordinator_agent_id = canonical_uuid(&request.coordinator_agent_id)?;
    let outbox_migration_id = request
        .outbox_migration_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;

    let preflight = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            preflight_forge_settle(runtime, workspace_id, dag_run_id, request_id)
        })
        .await?;
    let (candidate_run, gate) = match preflight {
        Ok(valid) => valid,
        Err(err) => return map_dag_run_error(err),
    };
    let Some(converged_commit_oid) = candidate_run
        .converged_commit_oid()
        .map(|oid| oid.as_str().to_owned())
    else {
        return map_dag_run_error(DagRunError::InvalidStateTransition(
            "DAG run has no converged commit OID",
        ));
    };
    let Some(expected_tree) = candidate_run.converged_tree_blake3() else {
        return map_dag_run_error(DagRunError::InvalidStateTransition(
            "DAG run has no converged tree digest",
        ));
    };
    let Some(expected_diff) = candidate_run.converged_diff_digest() else {
        return map_dag_run_error(DagRunError::InvalidStateTransition(
            "DAG run has no converged diff digest",
        ));
    };

    let observed_at_ms = current_timestamp_millis()?;
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let ws_uuid = workspace_id.into_uuid();
    let forge_settled = match authority
        .dag_run_settle(
            ForgeDagRunSettleInput {
                workspace_id: ws_uuid,
                session_id,
                principal,
                activity_id,
                coordinator_agent_id,
                dag_run_id,
                settlement_id: request_id,
                converged_commit_oid,
                expected_converged_tree_blake3: expected_tree,
                expected_converged_diff_digest: expected_diff,
                observed_at_ms,
            },
            permit,
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(err) => return map_coordinator_bridge_error(err),
    };

    let outbox_sync = if let Some(migration_id) = outbox_migration_id {
        match run_outbox_sync_page(
            &state,
            ws_uuid,
            migration_id,
            request.outbox_after_sequence.unwrap_or(0),
            DEFAULT_OUTBOX_SYNC_LIMIT,
        )
        .await?
        {
            Ok(summary) => Some(summary),
            Err(rejected) => return Ok(rejected),
        }
    } else {
        None
    };

    let publisher = state.clone();
    let settle_cmd = SettleDagRunCommand {
        request_id,
        workspace_id,
        dag_run_id,
        settled_at_ms: forge_settled.settled_at_ms,
    };
    let settled_outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let settled = runtime.settle_dag_run(settle_cmd)?;
            if let Ok(ref updated_run) = settled
                && !updated_run.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunChanged,
                    updated_run.dag_run_id(),
                    updated_run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(settled)
        })
        .await?;
    let settled_run = match settled_outcome {
        Ok(run) => run,
        Err(err) => return map_dag_run_error(err),
    };

    let purged_ephemeral = if request.purge_ephemeral {
        let purge_permit = Arc::clone(&state.forge_query_slots)
            .acquire_owned()
            .await
            .map_err(|_| ApiError::Unavailable)?;
        match authority
            .dag_run_purge(
                ForgeDagRunPurgeInput {
                    workspace_id: ws_uuid,
                    session_id,
                    principal,
                    dag_run_id,
                },
                purge_permit,
            )
            .await
        {
            Ok(purged) => purged,
            Err(err) => return map_coordinator_bridge_error(err),
        }
    } else {
        false
    };

    Ok(DagRunReply::Success(
        StatusCode::OK,
        ForgeSettleDagRunResponse {
            run: DagRunWire::from(&settled_run),
            gate: DagRunConvergenceGateWire::from(&gate),
            settlement_id: forge_settled.settlement_id,
            settled_file_count: forge_settled.settled_file_count,
            settled_at_ms: forge_settled.settled_at_ms,
            outbox_sequence: forge_settled.outbox_sequence,
            outbox_sync,
            purged_ephemeral,
        },
    ))
}

/// `POST /internal/v1/workspaces/{workspace_id}/autonomy-outbox/sync`:
/// Pulls one bounded effect-fact outbox page from Forge and reconciles
/// `DAG_SETTLED_KIND = 5` and `DAG_RUN_SETTLED_KIND = 6` facts idempotently.
pub(super) async fn sync_autonomy_outbox(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<SyncAutonomyOutboxRequest>,
) -> Result<DagRunReply<SyncAutonomyOutboxResponse>, ApiError> {
    let workspace_id = authorize_workspace_scope(&state, principal, &workspace_path)?;
    let migration_id = canonical_uuid(&request.migration_id)?;
    let limit = request.limit.unwrap_or(DEFAULT_OUTBOX_SYNC_LIMIT);
    if limit == 0 || limit > MAX_OUTBOX_SYNC_LIMIT {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }

    match run_outbox_sync_page(
        &state,
        workspace_id.into_uuid(),
        migration_id,
        request.after_sequence,
        limit,
    )
    .await?
    {
        Ok(summary) => Ok(DagRunReply::Success(StatusCode::OK, summary)),
        Err(rejected) => Ok(rejected),
    }
}

async fn run_outbox_sync_page<T>(
    state: &BackendState,
    workspace_uuid: Uuid,
    migration_id: Uuid,
    after_sequence: u64,
    limit: u32,
) -> Result<Result<SyncAutonomyOutboxResponse, DagRunReply<T>>, ApiError> {
    state
        .runtime
        .ensure_broker_owner()
        .await
        .map_err(RuntimeError::BrokerOwner)
        .map_err(ApiError::Runtime)?;

    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    let destination_id = state.runtime.destination_id();
    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let page = match authority
        .autonomy_outbox_page(
            ForgeAutonomyOutboxPageInput {
                workspace_id: workspace_uuid,
                migration_id,
                destination_id,
                after_sequence,
                limit,
            },
            permit,
        )
        .await
    {
        Ok(page) => page,
        Err(err) => return map_coordinator_bridge_error(err).map(Err),
    };

    let outbox_bridge = state.autonomy_outbox.clone();
    let publisher = state.clone();
    let applied = state
        .run_mutation(move |runtime| {
            Ok(ingest_outbox_page(
                runtime,
                &outbox_bridge,
                &publisher,
                workspace_uuid,
                &page,
            ))
        })
        .await?;
    match applied {
        Ok(summary) => Ok(Ok(summary)),
        Err(err) => map_dag_run_dispatch_error(*err).map(Err),
    }
}

fn ingest_outbox_page(
    runtime: &heterarchy_orchestration_runtime::OrchestrationRuntime,
    outbox_bridge: &heterarchy_orchestration_runtime::AutonomyOutboxBridge,
    publisher: &BackendState,
    workspace_uuid: Uuid,
    page: &forge_wire::ops::effect_facts::wire::EffectFactOutboxResponse,
) -> Result<SyncAutonomyOutboxResponse, Box<DagRunDispatchError>> {
    let prior_dag_settled_total =
        count_dag_settled_in_catalog(runtime, page.migration_id).map_err(Box::new)?;
    let report = apply_autonomy_outbox_page(outbox_bridge, page)?;
    let post_dag_settled_total =
        count_dag_settled_in_catalog(runtime, page.migration_id).map_err(Box::new)?;

    let dag_settled_count = post_dag_settled_total.saturating_sub(prior_dag_settled_total);
    let fresh_dag_run_settlements: Vec<_> = report
        .dag_run_settlements
        .iter()
        .filter(|receipt| !receipt.replayed)
        .collect();
    let dag_run_settled_count = fresh_dag_run_settlements.len();

    for receipt in fresh_dag_run_settlements {
        publisher.publish_state_changed(
            RealtimeEventKind::DagRunChanged,
            receipt.run.dag_run_id(),
            receipt.run.revision(),
            Some(workspace_uuid),
        );
        publisher.publish_state_changed(
            RealtimeEventKind::SettlementProjected,
            receipt.settlement_id,
            receipt.sequence.max(1),
            Some(workspace_uuid),
        );
    }
    if dag_settled_count > 0 {
        publisher.require_snapshot_resync();
    }

    let core_applied: usize = report.core_progress.map_or(0, |p| {
        usize::try_from(p.applied_count()).unwrap_or(usize::MAX)
    });
    let core_last_seq: u64 = report.core_progress.map_or(
        0,
        heterarchy_orchestration_operations::EffectFactConsumerProgress::last_sequence,
    );
    let dag_run_last_seq = outbox_bridge
        .last_dag_run_settled_sequence(page.migration_id)
        .map_err(Box::new)?;
    let page_tail_seq = page.entries.last().map_or(page.after, |e| e.sequence);
    let last_sequence = core_last_seq.max(dag_run_last_seq).max(page_tail_seq);

    Ok(SyncAutonomyOutboxResponse {
        applied_count: core_applied.saturating_add(dag_run_settled_count),
        dag_settled_count,
        dag_run_settled_count,
        last_sequence,
    })
}

fn count_dag_settled_in_catalog(
    runtime: &heterarchy_orchestration_runtime::OrchestrationRuntime,
    migration_id: Uuid,
) -> Result<usize, DagRunDispatchError> {
    runtime
        .dag_settled_projection(migration_id)
        .map(|rows| rows.len())
        .map_err(|_| DagRunDispatchError::OperationsCatalogPoisoned)
}

fn preflight_forge_settle(
    runtime: &heterarchy_orchestration_runtime::OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    request_id: Uuid,
) -> Result<
    Result<
        (
            DagRunRecord,
            heterarchy_orchestration_operations::DagRunConvergenceGateOutcome,
        ),
        DagRunError,
    >,
    RuntimeError,
> {
    let Some(run) = (match runtime.get_dag_run(workspace_id, dag_run_id)? {
        Ok(opt) => opt,
        Err(err) => return Ok(Err(err)),
    }) else {
        return Ok(Err(DagRunError::NotFound("dag_run")));
    };
    match run.state() {
        DagRunState::CandidateReady => {}
        DagRunState::Settled if run.settlement_request_id() == Some(request_id) => {}
        _ => {
            return Ok(Err(DagRunError::InvalidStateTransition(
                "DAG run must be CANDIDATE_READY before forge-settle",
            )));
        }
    }
    let gate = match runtime.verify_dag_run_convergence_gate(workspace_id, dag_run_id)? {
        Ok(gate) => gate,
        Err(DagRunError::ReviewNotAccepted)
            if is_readonly_coordinator_only_baseline_run(runtime, &run)? =>
        {
            return Ok(Err(DagRunError::ReviewNotAccepted));
        }
        Err(err) => return Ok(Err(err)),
    };
    // Forge `dag_run_settle` is irreversible, so the Orchestration acceptance gate that
    // `settle_dag_run` applies afterwards must already pass here.
    if run.state() == DagRunState::CandidateReady
        && let Err(err) =
            runtime.verify_dag_run_acceptance_criteria_met(workspace_id, dag_run_id)?
    {
        return Ok(Err(err));
    }
    Ok(Ok((run, gate)))
}

fn select_convergence_candidates(
    members: &[DagRunMemberRecord],
    explicit_ids: &[Uuid],
) -> Result<
    Result<Vec<DagRunConvergenceCandidate>, DagRunReply<ForgeConvergeDagRunResponse>>,
    ApiError,
> {
    let selected: Vec<&DagRunMemberRecord> = if explicit_ids.is_empty() {
        members
            .iter()
            .filter(|member| {
                member.member_state() != DagRunMemberState::Killed
                    && matches!(
                        member.role_kind(),
                        DagRunRoleKind::Worker | DagRunRoleKind::Helper
                    )
                    && member.last_output_commit_oid().is_some()
                    && member.last_output_tree_blake3().is_some()
            })
            .collect()
    } else {
        let mut by_id = Vec::with_capacity(explicit_ids.len());
        for &target_id in explicit_ids {
            let Some(member) = members.iter().find(|m| m.member_id() == target_id) else {
                return Err(ApiError::NotFound);
            };
            if member.member_state() == DagRunMemberState::Killed {
                return Ok(Err(DagRunReply::DomainRejected(
                    StatusCode::CONFLICT,
                    DagRunErrorResponse::permanent(
                        "INVALID_STATE_TRANSITION",
                        format!("cannot converge killed DAG-run member {target_id}"),
                    ),
                )));
            }
            by_id.push(member);
        }
        by_id
    };

    if selected.is_empty() || selected.len() > MAX_DAG_RUN_CONVERGENCE_CANDIDATES {
        return Ok(Err(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_CONVERGENCE_CANDIDATES",
                format!(
                    "expected 1..={MAX_DAG_RUN_CONVERGENCE_CANDIDATES} captured DAG-run candidates, got {}",
                    selected.len()
                ),
            ),
        )));
    }

    let mut out = Vec::with_capacity(selected.len());
    for member in selected {
        let (Some(commit_oid), Some(_tree_blake3)) = (
            member.last_output_commit_oid(),
            member.last_output_tree_blake3(),
        ) else {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "MISSING_MEMBER_OUTPUT_CAPTURE",
                    format!(
                        "DAG-run member {} has no captured output snapshot",
                        member.member_id()
                    ),
                ),
            )));
        };
        out.push(DagRunConvergenceCandidate {
            member_id: DagRunMemberId::from_uuid(member.member_id()),
            expected_output_commit_oid: Some(commit_oid.as_str().to_owned()),
            expected_diff_digest: None,
        });
    }
    Ok(Ok(out))
}

const fn map_bridge_to_dispatch_error(error: CoordinatorAuthorityError) -> DagRunDispatchError {
    match error {
        CoordinatorAuthorityError::Denied => DagRunDispatchError::ForgeBridge("denied"),
        CoordinatorAuthorityError::Stale => DagRunDispatchError::ForgeBridge("stale"),
        CoordinatorAuthorityError::Unavailable => DagRunDispatchError::ForgeBridge("unavailable"),
    }
}
