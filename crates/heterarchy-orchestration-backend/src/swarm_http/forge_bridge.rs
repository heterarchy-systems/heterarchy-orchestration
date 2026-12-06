//! East-West `Orchestration <-> Forge` Swarm auto-provision/capture, 3-way merge
//! convergence, standalone settlement, and autonomy outbox sync HTTP handlers.

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use forge_backend::ops::effect_facts::wire::{EffectFactOutboxResponse, EffectFactWire};
use forge_control::SwarmConvergenceCandidate;
use forge_domain::{AuthenticatedPrincipal, SwarmMemberId, WorkspaceId};
use heterarchy_orchestration_operations::{
    EffectFactConsumerProgress, SettleStandaloneSwarmCommand, SwarmCommitOid,
    SwarmConvergenceGateOutcome, SwarmError, SwarmMemberRecord, SwarmMemberState, SwarmRunMode,
    SwarmRunRecord, SwarmRunSnapshot, SwarmRunState, SwarmWorkspaceMode,
};
use heterarchy_orchestration_runtime::{
    AutonomyOutboxApplyReport, AutonomyOutboxBridge, OrchestrationRuntime, SwarmDispatchError,
    SwarmDispatchTurnRequest,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::coordinator_authority::{
    CoordinatorAuthority, CoordinatorAuthorityError, ForgeAutonomyOutboxPageInput,
    ForgeSwarmCaptureInput, ForgeSwarmConvergeBridgeOutcome, ForgeSwarmConvergeInput,
    ForgeSwarmHybridMaterializeInput, ForgeSwarmProvisionInput, ForgeSwarmPurgeInput,
    ForgeSwarmSettleInput,
};
use crate::realtime::RealtimeEventKind;
use crate::wire::swarm::{
    DispatchSwarmTurnRequest, DispatchSwarmTurnResponse, ForgeConvergeSwarmRequest,
    ForgeConvergeSwarmResponse, ForgeSettleSwarmRequest, ForgeSettleSwarmResponse,
    SwarmConvergenceGateWire, SwarmConvergenceTarget, SwarmErrorResponse, SwarmRunWire,
    SyncAutonomyOutboxRequest, SyncAutonomyOutboxResponse,
};
use crate::{ApiError, BackendState, RuntimeError, canonical_uuid, current_timestamp_millis};

use super::authorize_run_scope;
use super::authorize_workspace_scope;
use super::error_mapping::{SwarmReply, map_swarm_dispatch_error, map_swarm_error};
use super::projections::{
    ParsedConvergenceInput, enrich_dispatch_turn_response, execute_converge_swarm,
};

const DEFAULT_OUTBOX_SYNC_LIMIT: u32 = 64;
const MAX_OUTBOX_SYNC_LIMIT: u32 = 64;

/// Request to verify the adversarial `Verifier` quorum gate and materialize a
/// `CandidateReady` `DagNodeHybrid` Swarm run into its target Forge DAG node worktree.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeMaterializeHybridRequest {
    pub request_id: String,
    pub session_id: String,
    pub activity_id: String,
    pub expected_goal_revision: i64,
    #[serde(default)]
    pub purge_ephemeral: bool,
}

/// Response returned after Forge materializes a converged `DagNodeHybrid` candidate
/// into its owning DAG node worktree without marking the Swarm run `Settled`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForgeMaterializeHybridResponse {
    pub run: SwarmRunWire,
    pub gate: SwarmConvergenceGateWire,
    pub settlement_id: Uuid,
    pub goal_id: Uuid,
    pub dag_revision: i64,
    pub node_id: Uuid,
    pub converged_commit_oid: String,
    pub settled_file_count: usize,
    pub settled_at_ms: i64,
    pub upserted_paths: Vec<String>,
    pub deleted_paths: Vec<String>,
    pub purged_ephemeral: bool,
}

/// Execute a Forge-backed Swarm member turn (worktree provision + optional verifier
/// auto-converge + clean-exit capture hook) and return the raw dispatcher outcome.
pub(crate) async fn dispatch_turn_with_forge_session_raw(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    mut dispatch_request: SwarmDispatchTurnRequest,
    forge_session_id: Uuid,
) -> Result<
    Result<
        heterarchy_orchestration_runtime::SwarmDispatchedTurnOutcome,
        SwarmReply<DispatchSwarmTurnResponse>,
    >,
    ApiError,
> {
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    let workspace_id = dispatch_request.workspace_id;
    let swarm_run_id = dispatch_request.swarm_run_id;
    let member_id = dispatch_request.member_id;

    let (run, member) = match load_and_prepare_member_for_forge_dispatch(
        state,
        &authority,
        principal,
        forge_session_id,
        workspace_id,
        swarm_run_id,
        member_id,
        dispatch_request.dispatched_at_ms,
    )
    .await?
    {
        Ok(pair) => pair,
        Err(reply) => return Ok(Err(reply)),
    };
    let worktree = match provision_member_worktree(
        state,
        &authority,
        principal,
        forge_session_id,
        &dispatch_request,
        (&run, &member),
    )
    .await?
    {
        Ok(valid) => valid,
        Err(rejected) => return Ok(Err(rejected)),
    };
    dispatch_request.default_worktree = worktree;

    let should_capture = matches!(
        member.workspace_mode(),
        SwarmWorkspaceMode::Share | SwarmWorkspaceMode::Branch
    );
    let capture_slots = Arc::clone(&state.forge_query_slots);
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_swarm_dispatch_with_clean_exit_hook(
            principal,
            dispatch_request,
            move |req, _snapshot| {
                let dispatched_at_ms = req.dispatched_at_ms;
                let run_id = req.swarm_run_id;
                let target_member_id = req.member_id;
                async move {
                    if !should_capture {
                        return Ok(None);
                    }
                    let capture_permit = capture_slots
                        .acquire_owned()
                        .await
                        .map_err(|_| SwarmDispatchError::SemaphoreClosed)?;
                    let captured_at_ms = current_timestamp_millis()
                        .unwrap_or(dispatched_at_ms)
                        .max(dispatched_at_ms);
                    let output = authority
                        .swarm_member_capture(
                            ForgeSwarmCaptureInput {
                                workspace_id: ws_uuid,
                                session_id: forge_session_id,
                                principal,
                                swarm_run_id: run_id,
                                member_id: target_member_id,
                                captured_at_ms,
                            },
                            capture_permit,
                        )
                        .await
                        .map_err(map_bridge_error_to_dispatch)?;
                    Ok(Some(output))
                }
            },
        )
        .await?;
    match outcome {
        Ok(dispatched) => Ok(Ok(dispatched)),
        Err(err) => map_swarm_dispatch_error(err).map(Err),
    }
}

pub(super) async fn dispatch_with_forge_session(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    dispatch_request: SwarmDispatchTurnRequest,
    raw_session_id: &str,
) -> Result<SwarmReply<DispatchSwarmTurnResponse>, ApiError> {
    let forge_session_id = canonical_uuid(raw_session_id)?;
    match dispatch_turn_with_forge_session_raw(state, principal, dispatch_request, forge_session_id)
        .await?
    {
        Ok(dispatched) => Ok(SwarmReply::Success(
            StatusCode::OK,
            enrich_dispatch_turn_response(state, &dispatched).await?,
        )),
        Err(reply) => Ok(reply),
    }
}

async fn provision_member_worktree(
    state: &BackendState,
    authority: &CoordinatorAuthority,
    principal: AuthenticatedPrincipal,
    forge_session_id: Uuid,
    dispatch_request: &SwarmDispatchTurnRequest,
    run_and_member: (&SwarmRunRecord, &SwarmMemberRecord),
) -> Result<
    Result<
        heterarchy_orchestration_operations::ForgeWorktreeRef,
        SwarmReply<DispatchSwarmTurnResponse>,
    >,
    ApiError,
> {
    let (run, member) = run_and_member;
    let candidate_commit_oid = select_provision_candidate_oid(run, member);
    let provision_permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let provisioned = match authority
        .swarm_workspace_provision(
            ForgeSwarmProvisionInput {
                workspace_id: dispatch_request.workspace_id.into_uuid(),
                session_id: forge_session_id,
                principal,
                swarm_run_id: dispatch_request.swarm_run_id,
                member_id: dispatch_request.member_id,
                mode: member.workspace_mode(),
                run_mode: run.mode(),
                candidate_commit_oid,
                observed_at_ms: dispatch_request.dispatched_at_ms,
            },
            provision_permit,
        )
        .await
    {
        Ok(receipt) => receipt,
        Err(err) => return map_coordinator_bridge_error(err).map(Err),
    };
    if let Some(existing_wt) = member.worktree_path()
        && existing_wt != &provisioned.worktree
    {
        return Ok(Err(SwarmReply::DomainRejected(
            StatusCode::CONFLICT,
            SwarmErrorResponse::permanent(
                "INVALID_WORKTREE_PATH",
                "stored Swarm member worktree_path conflicts with Forge provisioned worktree",
            ),
        )));
    }
    Ok(Ok(provisioned.worktree))
}

static AUTO_CONVERGE_RUN_LOCKS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::BTreeMap<Uuid, Arc<tokio::sync::Mutex<()>>>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::BTreeMap::new()));

fn acquire_auto_converge_run_mutex(swarm_run_id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
    let mut guard = AUTO_CONVERGE_RUN_LOCKS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.retain(|&id, entry| id == swarm_run_id || Arc::strong_count(entry) > 1);
    Arc::clone(
        guard
            .entry(swarm_run_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

#[allow(clippy::too_many_arguments)]
async fn load_and_prepare_member_for_forge_dispatch(
    state: &BackendState,
    authority: &CoordinatorAuthority,
    principal: AuthenticatedPrincipal,
    forge_session_id: Uuid,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    member_id: Uuid,
    dispatched_at_ms: i64,
) -> Result<
    Result<(SwarmRunRecord, SwarmMemberRecord), SwarmReply<DispatchSwarmTurnResponse>>,
    ApiError,
> {
    let (run, member) =
        match load_run_and_member(state, principal, workspace_id, swarm_run_id, member_id).await? {
            Ok(pair) => pair,
            Err(err) => return map_swarm_dispatch_error(err).map(Err),
        };
    if member.role_kind() != heterarchy_orchestration_operations::SwarmRoleKind::Verifier
        || member.workspace_mode() != SwarmWorkspaceMode::Inherit
        || run.converged_commit_oid().is_some()
    {
        return Ok(Ok((run, member)));
    }
    if let Some(rejected) = maybe_auto_converge_for_verifier(
        state,
        authority,
        principal,
        forge_session_id,
        workspace_id,
        swarm_run_id,
        dispatched_at_ms,
    )
    .await?
    {
        return Ok(Err(rejected));
    }
    match load_run_and_member(state, principal, workspace_id, swarm_run_id, member_id).await? {
        Ok(pair) => Ok(Ok(pair)),
        Err(err) => map_swarm_dispatch_error(err).map(Err),
    }
}

async fn maybe_auto_converge_for_verifier(
    state: &BackendState,
    authority: &CoordinatorAuthority,
    principal: AuthenticatedPrincipal,
    forge_session_id: Uuid,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    dispatched_at_ms: i64,
) -> Result<Option<SwarmReply<DispatchSwarmTurnResponse>>, ApiError> {
    let run_mutex = acquire_auto_converge_run_mutex(swarm_run_id);
    let _run_guard = run_mutex.lock().await;

    let already_converged = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let run = runtime
                .get_swarm_run(workspace_id, swarm_run_id)?
                .ok()
                .flatten();
            Ok(run.is_some_and(|r| r.converged_commit_oid().is_some()))
        })
        .await?;
    if already_converged {
        return Ok(None);
    }

    let Ok(Some(candidates)) =
        resolve_convergence_candidates(state, principal, workspace_id, swarm_run_id, Vec::new())
            .await?
    else {
        return Ok(None);
    };

    let observed_at_ms = current_timestamp_millis()
        .unwrap_or(dispatched_at_ms)
        .max(dispatched_at_ms);
    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let bridge_outcome = match authority
        .swarm_converge(
            ForgeSwarmConvergeInput {
                workspace_id: workspace_id.into_uuid(),
                session_id: forge_session_id,
                principal,
                swarm_run_id,
                candidates,
                observed_at_ms,
            },
            permit,
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(err) => return map_coordinator_bridge_error(err).map(Some),
    };

    match bridge_outcome {
        ForgeSwarmConvergeBridgeOutcome::Conflict {
            conflicting_member_id,
            conflicting_paths,
        } => Ok(Some(SwarmReply::DomainRejected(
            StatusCode::CONFLICT,
            SwarmErrorResponse::permanent(
                "ORCHESTRATION_CONFLICT",
                format!(
                    "SWARM_MERGE_CONFLICT on member {conflicting_member_id}: {}",
                    conflicting_paths.join(", ")
                ),
            ),
        ))),
        ForgeSwarmConvergeBridgeOutcome::Converged {
            converged_commit_oid,
            converged_tree_blake3,
            converged_diff_digest,
            changed_files: _,
        } => {
            let input = ParsedConvergenceInput {
                request_id: Uuid::now_v7(),
                workspace_id,
                swarm_run_id,
                converged_commit_oid,
                converged_tree_blake3,
                converged_diff_digest,
                target: Some(SwarmConvergenceTarget::CandidateReady),
                stage_candidate_only: true,
                observed_at_ms,
            };
            persist_auto_converged_candidate(state, principal, input).await
        }
    }
}

async fn persist_auto_converged_candidate(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    input: ParsedConvergenceInput,
) -> Result<Option<SwarmReply<DispatchSwarmTurnResponse>>, ApiError> {
    let publisher = state.clone();
    let ws_uuid = input.workspace_id.into_uuid();
    let staged = state
        .run_operator_mutation(principal, move |runtime| {
            let result = execute_converge_swarm(runtime, &input)?;
            if let Ok((ref run, _, _)) = result
                && !run.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::SwarmRunChanged,
                    run.swarm_run_id(),
                    run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(result)
        })
        .await?;
    match staged {
        Ok(_) => Ok(None),
        Err(err) => map_swarm_error(err).map(Some),
    }
}

pub(super) async fn forge_converge_swarm(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ForgeConvergeSwarmRequest>,
) -> Result<SwarmReply<ForgeConvergeSwarmResponse>, ApiError> {
    let (workspace_id, swarm_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let session_id = canonical_uuid(&request.session_id)?;
    let explicit_ids = request
        .candidate_member_ids
        .iter()
        .map(|raw| canonical_uuid(raw))
        .collect::<Result<Vec<_>, _>>()?;
    let observed_at_ms = current_timestamp_millis()?;
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;

    let candidates = match resolve_convergence_candidates(
        &state,
        principal,
        workspace_id,
        swarm_run_id,
        explicit_ids,
    )
    .await?
    {
        Ok(Some(list)) => list,
        Ok(None) => {
            return map_swarm_error(SwarmError::InvalidStateTransition(
                "no Share/Branch Swarm members have captured output to converge",
            ));
        }
        Err(err) => return map_swarm_error(err),
    };

    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let bridge_outcome = match authority
        .swarm_converge(
            ForgeSwarmConvergeInput {
                workspace_id: workspace_id.into_uuid(),
                session_id,
                principal,
                swarm_run_id,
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

    match bridge_outcome {
        ForgeSwarmConvergeBridgeOutcome::Conflict {
            conflicting_member_id,
            conflicting_paths,
        } => Ok(SwarmReply::DomainRejected(
            StatusCode::CONFLICT,
            SwarmErrorResponse::permanent(
                "ORCHESTRATION_CONFLICT",
                format!(
                    "SWARM_MERGE_CONFLICT on member {conflicting_member_id}: {}",
                    conflicting_paths.join(", ")
                ),
            ),
        )),
        ForgeSwarmConvergeBridgeOutcome::Converged {
            converged_commit_oid,
            converged_tree_blake3,
            converged_diff_digest,
            changed_files,
        } => {
            let input = ParsedConvergenceInput {
                request_id,
                workspace_id,
                swarm_run_id,
                converged_commit_oid,
                converged_tree_blake3,
                converged_diff_digest,
                target: Some(SwarmConvergenceTarget::CandidateReady),
                stage_candidate_only: request.stage_candidate_only,
                observed_at_ms,
            };
            stage_forge_converged_candidate(&state, principal, input, changed_files).await
        }
    }
}

pub(super) async fn forge_settle_swarm(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ForgeSettleSwarmRequest>,
) -> Result<SwarmReply<ForgeSettleSwarmResponse>, ApiError> {
    let (workspace_id, swarm_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let parsed = parse_forge_settle_request(&request)?;
    let observed_at_ms = current_timestamp_millis()?;
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;

    let (candidate_run, gate) = match verify_settle_preflight(
        &state,
        principal,
        workspace_id,
        swarm_run_id,
        parsed.request,
    )
    .await?
    {
        Ok(pair) => pair,
        Err(err) => return map_swarm_error(err),
    };
    let forge_settled = match settle_candidate_on_forge(
        &state,
        &authority,
        principal,
        &parsed,
        (workspace_id, swarm_run_id, observed_at_ms),
        &candidate_run,
    )
    .await?
    {
        Ok(receipt) => receipt,
        Err(rejected) => return Ok(rejected),
    };

    let settled_run = match commit_standalone_settled_run(
        &state,
        principal,
        workspace_id,
        swarm_run_id,
        parsed.request,
        forge_settled.settled_at_ms.max(observed_at_ms),
    )
    .await?
    {
        Ok(run) => run,
        Err(err) => return map_swarm_error(err),
    };

    finalize_post_settle_sync_and_purge(
        &state,
        &authority,
        principal,
        (workspace_id.into_uuid(), swarm_run_id),
        &parsed,
        (settled_run, gate, forge_settled),
    )
    .await
}

pub(super) async fn forge_materialize_hybrid(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ForgeMaterializeHybridRequest>,
) -> Result<SwarmReply<ForgeMaterializeHybridResponse>, ApiError> {
    let (workspace_id, swarm_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let parsed = parse_forge_materialize_hybrid_request(&request)?;
    let observed_at_ms = current_timestamp_millis()?;
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;

    let preflight =
        match verify_hybrid_materialize_preflight(&state, principal, workspace_id, swarm_run_id)
            .await?
        {
            Ok(preflight) => preflight,
            Err(err) => return map_swarm_error(err),
        };

    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let materialized = match authority
        .swarm_materialize_hybrid(
            ForgeSwarmHybridMaterializeInput {
                workspace_id: workspace_id.into_uuid(),
                session_id: parsed.session_id,
                principal,
                activity_id: parsed.activity_id,
                swarm_run_id,
                settlement_id: parsed.request_id,
                goal_id: preflight.goal_id,
                expected_goal_revision: parsed.expected_goal_revision,
                expected_dag_revision: preflight.dag_revision,
                node_id: preflight.node_id,
                converged_commit_oid: preflight.converged_commit_oid.as_str().to_owned(),
                expected_converged_tree_blake3: preflight.converged_tree_blake3,
                expected_converged_diff_digest: preflight.converged_diff_digest,
                observed_at_ms,
            },
            permit,
        )
        .await
    {
        Ok(outcome) => outcome,
        Err(err) => return map_coordinator_bridge_error(err),
    };

    let purged_ephemeral = if parsed.purge_ephemeral {
        match purge_forge_swarm_ephemeral(
            &state,
            &authority,
            principal,
            workspace_id.into_uuid(),
            parsed.session_id,
            swarm_run_id,
        )
        .await?
        {
            Ok(purged) => purged,
            Err(rejected) => return Ok(rejected),
        }
    } else {
        false
    };

    Ok(SwarmReply::Success(
        StatusCode::OK,
        ForgeMaterializeHybridResponse {
            run: SwarmRunWire::from(&preflight.run),
            gate: SwarmConvergenceGateWire::from(&preflight.gate),
            settlement_id: materialized.settlement_id,
            goal_id: materialized.goal_id,
            dag_revision: materialized.dag_revision,
            node_id: materialized.node_id,
            converged_commit_oid: materialized.converged_commit_oid.into_inner(),
            settled_file_count: materialized.settled_file_count,
            settled_at_ms: materialized.settled_at_ms,
            upserted_paths: materialized.upserted_paths,
            deleted_paths: materialized.deleted_paths,
            purged_ephemeral,
        },
    ))
}

pub(super) async fn sync_autonomy_outbox(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<SyncAutonomyOutboxRequest>,
) -> Result<SwarmReply<SyncAutonomyOutboxResponse>, ApiError> {
    let workspace_id = authorize_workspace_scope(&state, principal, &workspace_path)?;
    let migration_id = canonical_uuid(&request.migration_id)?;
    let limit = match request.limit {
        Some(0) => return Err(ApiError::Runtime(RuntimeError::InvalidInput)),
        Some(explicit) if explicit > MAX_OUTBOX_SYNC_LIMIT => {
            return Err(ApiError::Runtime(RuntimeError::InvalidInput));
        }
        Some(explicit) => explicit,
        None => DEFAULT_OUTBOX_SYNC_LIMIT,
    };
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    execute_outbox_sync(
        &state,
        &authority,
        principal,
        OutboxSyncParams {
            workspace_id: workspace_id.into_uuid(),
            migration_id,
            after_sequence: request.after_sequence,
            limit,
        },
    )
    .await
}

struct ParsedForgeSettleRequest {
    request: Uuid,
    session: Uuid,
    activity: Option<Uuid>,
    coordinator_agent: Uuid,
    outbox_migration: Option<Uuid>,
    after_sequence: u64,
    purge_ephemeral: bool,
}

fn parse_forge_settle_request(
    request: &ForgeSettleSwarmRequest,
) -> Result<ParsedForgeSettleRequest, ApiError> {
    Ok(ParsedForgeSettleRequest {
        request: canonical_uuid(&request.request_id)?,
        session: canonical_uuid(&request.session_id)?,
        activity: request
            .activity_id
            .as_deref()
            .map(canonical_uuid)
            .transpose()?,
        coordinator_agent: canonical_uuid(&request.coordinator_agent_id)?,
        outbox_migration: request
            .outbox_migration_id
            .as_deref()
            .map(canonical_uuid)
            .transpose()?,
        after_sequence: request.outbox_after_sequence.unwrap_or(0),
        purge_ephemeral: request.purge_ephemeral,
    })
}

struct ParsedForgeMaterializeHybridRequest {
    request_id: Uuid,
    session_id: Uuid,
    activity_id: Uuid,
    expected_goal_revision: i64,
    purge_ephemeral: bool,
}

fn parse_forge_materialize_hybrid_request(
    request: &ForgeMaterializeHybridRequest,
) -> Result<ParsedForgeMaterializeHybridRequest, ApiError> {
    if request.expected_goal_revision <= 0 {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    Ok(ParsedForgeMaterializeHybridRequest {
        request_id: canonical_uuid(&request.request_id)?,
        session_id: canonical_uuid(&request.session_id)?,
        activity_id: canonical_uuid(&request.activity_id)?,
        expected_goal_revision: request.expected_goal_revision,
        purge_ephemeral: request.purge_ephemeral,
    })
}

fn extract_candidate_digests(
    candidate_run: &SwarmRunRecord,
) -> Result<(SwarmCommitOid, [u8; 32], [u8; 32]), SwarmError> {
    let converged_oid =
        candidate_run
            .converged_commit_oid()
            .cloned()
            .ok_or(SwarmError::InvalidStateTransition(
                "candidate run is missing converged_commit_oid",
            ))?;
    let (Some(tree_blake3), Some(diff_digest)) = (
        candidate_run.converged_tree_blake3(),
        candidate_run.converged_diff_digest(),
    ) else {
        return Err(SwarmError::InvalidStateTransition(
            "candidate run is missing converged digests",
        ));
    };
    Ok((converged_oid, tree_blake3, diff_digest))
}

async fn settle_candidate_on_forge(
    state: &BackendState,
    authority: &CoordinatorAuthority,
    principal: AuthenticatedPrincipal,
    parsed: &ParsedForgeSettleRequest,
    coords: (WorkspaceId, Uuid, i64),
    candidate_run: &SwarmRunRecord,
) -> Result<
    Result<
        crate::coordinator_authority::ForgeSwarmSettleBridgeOutcome,
        SwarmReply<ForgeSettleSwarmResponse>,
    >,
    ApiError,
> {
    let (workspace_id, swarm_run_id, observed_at_ms) = coords;
    let (converged_oid, tree_blake3, diff_digest) = match extract_candidate_digests(candidate_run) {
        Ok(parts) => parts,
        Err(err) => return map_swarm_error(err).map(Err),
    };
    let settle_permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    match authority
        .swarm_settle_standalone(
            ForgeSwarmSettleInput {
                workspace_id: workspace_id.into_uuid(),
                session_id: parsed.session,
                principal,
                activity_id: parsed.activity,
                coordinator_agent_id: parsed.coordinator_agent,
                swarm_run_id,
                settlement_id: parsed.request,
                converged_commit_oid: converged_oid.as_str().to_owned(),
                expected_converged_tree_blake3: tree_blake3,
                expected_converged_diff_digest: diff_digest,
                observed_at_ms,
            },
            settle_permit,
        )
        .await
    {
        Ok(receipt) => Ok(Ok(receipt)),
        Err(err) => map_coordinator_bridge_error(err).map(Err),
    }
}

async fn finalize_post_settle_sync_and_purge(
    state: &BackendState,
    authority: &CoordinatorAuthority,
    principal: AuthenticatedPrincipal,
    scope_ids: (Uuid, Uuid),
    parsed: &ParsedForgeSettleRequest,
    settled_parts: (
        SwarmRunRecord,
        heterarchy_orchestration_operations::SwarmConvergenceGateOutcome,
        crate::coordinator_authority::ForgeSwarmSettleBridgeOutcome,
    ),
) -> Result<SwarmReply<ForgeSettleSwarmResponse>, ApiError> {
    let (ws_uuid, swarm_run_id) = scope_ids;
    let (settled_run, gate, forge_settled) = settled_parts;
    let outbox_sync = match parsed.outbox_migration {
        Some(migration_id) => {
            match execute_outbox_sync(
                state,
                authority,
                principal,
                OutboxSyncParams {
                    workspace_id: ws_uuid,
                    migration_id,
                    after_sequence: parsed.after_sequence,
                    limit: DEFAULT_OUTBOX_SYNC_LIMIT,
                },
            )
            .await?
            {
                SwarmReply::Success(_, sync_resp) => Some(sync_resp),
                SwarmReply::DomainRejected(status, err) => {
                    return Ok(SwarmReply::DomainRejected(status, err));
                }
            }
        }
        None => None,
    };

    let purged_ephemeral = if parsed.purge_ephemeral {
        match purge_forge_swarm_ephemeral(
            state,
            authority,
            principal,
            ws_uuid,
            parsed.session,
            swarm_run_id,
        )
        .await?
        {
            Ok(purged) => purged,
            Err(rejected) => return Ok(rejected),
        }
    } else {
        false
    };

    Ok(SwarmReply::Success(
        StatusCode::OK,
        ForgeSettleSwarmResponse {
            run: SwarmRunWire::from(&settled_run),
            gate: SwarmConvergenceGateWire::from(&gate),
            settlement_id: forge_settled.settlement_id,
            settled_file_count: forge_settled.settled_file_count,
            settled_at_ms: forge_settled.settled_at_ms,
            outbox_sequence: forge_settled.outbox_sequence,
            outbox_sync,
            purged_ephemeral,
        },
    ))
}

async fn load_run_and_member(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    member_id: Uuid,
) -> Result<Result<(SwarmRunRecord, SwarmMemberRecord), SwarmDispatchError>, ApiError> {
    state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snapshot = match runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => {
                    return Ok(Err(SwarmDispatchError::Swarm(SwarmError::NotFound(
                        "swarm run",
                    ))));
                }
                Err(err) => return Ok(Err(SwarmDispatchError::Swarm(err))),
            };
            if snapshot.run().state().is_terminal() {
                return Ok(Err(SwarmDispatchError::Swarm(
                    SwarmError::InvalidStateTransition(
                        "cannot dispatch member on terminal Swarm run",
                    ),
                )));
            }
            let Some(member) = snapshot
                .members()
                .iter()
                .find(|m| m.member_id() == member_id)
                .cloned()
            else {
                return Ok(Err(SwarmDispatchError::Swarm(SwarmError::NotFound(
                    "swarm member",
                ))));
            };
            if member.member_state() != SwarmMemberState::WakeQueued {
                return Ok(Err(SwarmDispatchError::MemberNotWakeQueued {
                    member_id,
                    state: member.member_state(),
                }));
            }
            Ok(Ok((snapshot.run().clone(), member)))
        })
        .await
}

fn select_provision_candidate_oid(
    run: &SwarmRunRecord,
    member: &SwarmMemberRecord,
) -> Option<String> {
    let _previous_member_output = member.last_output_commit_oid();
    if member.workspace_mode() == SwarmWorkspaceMode::Inherit && member.turns_used() == 0 {
        run.converged_commit_oid()
            .map(|oid| oid.as_str().to_owned())
    } else {
        None
    }
}

async fn resolve_convergence_candidates(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    explicit_ids: Vec<Uuid>,
) -> Result<Result<Option<Vec<SwarmConvergenceCandidate>>, SwarmError>, ApiError> {
    state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snapshot = match runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => return Ok(Err(SwarmError::NotFound("swarm run"))),
                Err(err) => return Ok(Err(err)),
            };
            Ok(extract_candidates_from_snapshot(&snapshot, &explicit_ids))
        })
        .await
}

fn extract_candidates_from_snapshot(
    snapshot: &SwarmRunSnapshot,
    explicit_ids: &[Uuid],
) -> Result<Option<Vec<SwarmConvergenceCandidate>>, SwarmError> {
    if snapshot.run().state().is_terminal() {
        return Err(SwarmError::InvalidStateTransition(
            "cannot forge-converge a terminal Swarm run",
        ));
    }
    if explicit_ids.is_empty() {
        let auto_candidates = snapshot
            .members()
            .iter()
            .filter(|m| {
                matches!(
                    m.workspace_mode(),
                    SwarmWorkspaceMode::Share | SwarmWorkspaceMode::Branch
                )
            })
            .filter_map(|m| {
                m.last_output_commit_oid()
                    .map(|oid| SwarmConvergenceCandidate {
                        member_id: SwarmMemberId::from_uuid(m.member_id()),
                        expected_output_commit_oid: Some(oid.as_str().to_owned()),
                        expected_diff_digest: None,
                    })
            })
            .collect::<Vec<_>>();
        if auto_candidates.is_empty() {
            return Ok(None);
        }
        return Ok(Some(auto_candidates));
    }

    let mut ordered = Vec::with_capacity(explicit_ids.len());
    for &candidate_id in explicit_ids {
        let member = snapshot
            .members()
            .iter()
            .find(|m| m.member_id() == candidate_id)
            .ok_or(SwarmError::NotFound("swarm candidate member"))?;
        if !matches!(
            member.workspace_mode(),
            SwarmWorkspaceMode::Share | SwarmWorkspaceMode::Branch
        ) {
            return Err(SwarmError::InvalidStateTransition(
                "convergence candidate must be a Share or Branch member",
            ));
        }
        let Some(oid) = member.last_output_commit_oid() else {
            return Err(SwarmError::InvalidStateTransition(
                "convergence candidate member has no captured turn output",
            ));
        };
        ordered.push(SwarmConvergenceCandidate {
            member_id: SwarmMemberId::from_uuid(candidate_id),
            expected_output_commit_oid: Some(oid.as_str().to_owned()),
            expected_diff_digest: None,
        });
    }
    Ok(Some(ordered))
}

async fn stage_forge_converged_candidate(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    mut input: ParsedConvergenceInput,
    changed_files: Vec<String>,
) -> Result<SwarmReply<ForgeConvergeSwarmResponse>, ApiError> {
    let publisher = state.clone();
    let ws_uuid = input.workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let result = match execute_converge_swarm(runtime, &input)? {
                Ok(res) => Ok(res),
                Err(SwarmError::ReviewNotAccepted) if !input.stage_candidate_only => {
                    input.stage_candidate_only = true;
                    execute_converge_swarm(runtime, &input)?
                }
                Err(err) => Err(err),
            };
            if let Ok((ref run, _, _)) = result
                && !run.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::SwarmRunChanged,
                    run.swarm_run_id(),
                    run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(result)
        })
        .await?;
    match outcome {
        Ok((run, _settled, gate)) => Ok(SwarmReply::Success(
            StatusCode::OK,
            ForgeConvergeSwarmResponse {
                run: SwarmRunWire::from(&run),
                changed_files,
                gate: gate.as_ref().map(SwarmConvergenceGateWire::from),
            },
        )),
        Err(err) => map_swarm_error(err),
    }
}

async fn verify_settle_preflight(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    expected_request_id: Uuid,
) -> Result<Result<(SwarmRunRecord, SwarmConvergenceGateOutcome), SwarmError>, ApiError> {
    state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let run = match runtime.get_swarm_run(workspace_id, swarm_run_id)? {
                Ok(Some(run)) => run,
                Ok(None) => return Ok(Err(SwarmError::NotFound("swarm run"))),
                Err(err) => return Ok(Err(err)),
            };
            if matches!(run.mode(), SwarmRunMode::DagNodeHybrid { .. }) {
                return Ok(Err(SwarmError::DagNodeHybridCannotSettleDirectly));
            }
            match run.state() {
                SwarmRunState::CandidateReady => {}
                SwarmRunState::Settled
                    if run.settlement_request_id() == Some(expected_request_id) => {}
                _ => {
                    return Ok(Err(SwarmError::InvalidStateTransition(
                        "forge-settle requires CandidateReady or matching Settled replay",
                    )));
                }
            }
            let gate = match runtime.verify_swarm_convergence_gate(workspace_id, swarm_run_id)? {
                Ok(gate) => gate,
                Err(err) => return Ok(Err(err)),
            };
            Ok(Ok((run, gate)))
        })
        .await
}

struct HybridMaterializePreflight {
    run: SwarmRunRecord,
    gate: SwarmConvergenceGateOutcome,
    goal_id: Uuid,
    dag_revision: i64,
    node_id: Uuid,
    converged_commit_oid: SwarmCommitOid,
    converged_tree_blake3: [u8; 32],
    converged_diff_digest: [u8; 32],
}

async fn verify_hybrid_materialize_preflight(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
) -> Result<Result<HybridMaterializePreflight, SwarmError>, ApiError> {
    state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let run = match runtime.get_swarm_run(workspace_id, swarm_run_id)? {
                Ok(Some(run)) => run,
                Ok(None) => return Ok(Err(SwarmError::NotFound("swarm run"))),
                Err(err) => return Ok(Err(err)),
            };
            let SwarmRunMode::DagNodeHybrid {
                goal_id,
                dag_revision,
                node_id,
                ..
            } = run.mode()
            else {
                return Ok(Err(SwarmError::InvalidStateTransition(
                    "forge-materialize-hybrid requires a DagNodeHybrid Swarm run",
                )));
            };
            if run.state() != SwarmRunState::CandidateReady {
                return Ok(Err(SwarmError::InvalidStateTransition(
                    "forge-materialize-hybrid requires a CandidateReady DagNodeHybrid run",
                )));
            }
            let (converged_commit_oid, converged_tree_blake3, converged_diff_digest) =
                match extract_candidate_digests(&run) {
                    Ok(parts) => parts,
                    Err(err) => return Ok(Err(err)),
                };
            let gate = match runtime.verify_swarm_convergence_gate(workspace_id, swarm_run_id)? {
                Ok(gate) => gate,
                Err(err) => return Ok(Err(err)),
            };
            Ok(Ok(HybridMaterializePreflight {
                run,
                gate,
                goal_id: goal_id.into_uuid(),
                dag_revision: dag_revision.get(),
                node_id: node_id.into_uuid(),
                converged_commit_oid,
                converged_tree_blake3,
                converged_diff_digest,
            }))
        })
        .await
}

async fn commit_standalone_settled_run(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    request_id: Uuid,
    settled_at_ms: i64,
) -> Result<Result<SwarmRunRecord, SwarmError>, ApiError> {
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    state
        .run_operator_mutation(principal, move |runtime| {
            let outcome = runtime.settle_standalone_swarm_run(SettleStandaloneSwarmCommand {
                request_id,
                workspace_id,
                swarm_run_id,
                settled_at_ms,
            })?;
            if let Ok(ref settled_run) = outcome
                && !settled_run.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::SwarmRunChanged,
                    settled_run.swarm_run_id(),
                    settled_run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(outcome)
        })
        .await
}

async fn purge_forge_swarm_ephemeral<T>(
    state: &BackendState,
    authority: &CoordinatorAuthority,
    principal: AuthenticatedPrincipal,
    workspace_id: Uuid,
    session_id: Uuid,
    swarm_run_id: Uuid,
) -> Result<Result<bool, SwarmReply<T>>, ApiError> {
    let purge_permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    match authority
        .swarm_purge(
            ForgeSwarmPurgeInput {
                workspace_id,
                session_id,
                principal,
                swarm_run_id,
            },
            purge_permit,
        )
        .await
    {
        Ok(purged) => Ok(Ok(purged)),
        Err(err) => map_coordinator_bridge_error(err).map(Err),
    }
}

#[derive(Clone, Copy)]
struct OutboxSyncParams {
    workspace_id: Uuid,
    migration_id: Uuid,
    after_sequence: u64,
    limit: u32,
}

async fn execute_outbox_sync(
    state: &BackendState,
    authority: &CoordinatorAuthority,
    principal: AuthenticatedPrincipal,
    params: OutboxSyncParams,
) -> Result<SwarmReply<SyncAutonomyOutboxResponse>, ApiError> {
    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let destination_id = state.runtime.destination_id();
    let page = match authority
        .autonomy_outbox_page(
            ForgeAutonomyOutboxPageInput {
                workspace_id: params.workspace_id,
                migration_id: params.migration_id,
                destination_id,
                after_sequence: params.after_sequence,
                limit: params.limit,
            },
            permit,
        )
        .await
    {
        Ok(page) => page,
        Err(err) => return map_coordinator_bridge_error(err),
    };

    let outbox_bridge = state.autonomy_outbox.clone();
    let publisher = state.clone();
    let apply_result = state
        .run_operator_mutation(principal, move |runtime| {
            Ok(apply_page_and_publish_events(
                runtime,
                principal,
                &outbox_bridge,
                &publisher,
                params,
                &page,
            ))
        })
        .await?;
    match apply_result {
        Ok(response) => Ok(SwarmReply::Success(StatusCode::OK, response)),
        Err(err) => map_swarm_dispatch_error(*err),
    }
}

struct OutboxPublishScope<'a> {
    publisher: &'a BackendState,
    workspace_id: Uuid,
    after_sequence: u64,
    prev_core_seq: u64,
    prev_core_applied: u64,
    prev_swarm_seq: u64,
    post_swarm_seq: u64,
}

fn apply_page_and_publish_events(
    runtime: &OrchestrationRuntime,
    principal: AuthenticatedPrincipal,
    outbox_bridge: &AutonomyOutboxBridge,
    publisher: &BackendState,
    params: OutboxSyncParams,
    page: &EffectFactOutboxResponse,
) -> Result<SyncAutonomyOutboxResponse, Box<SwarmDispatchError>> {
    let (prev_core_seq, prev_core_applied) = runtime
        .coordination_source_cursor(params.workspace_id, None, principal)
        .ok()
        .flatten()
        .filter(|progress| progress.migration_id() == params.migration_id)
        .map_or((0, 0), |progress| {
            (progress.last_sequence(), progress.applied_count())
        });
    let prev_swarm_seq = outbox_bridge
        .last_swarm_settled_sequence(params.migration_id)
        .map_err(Box::new)?;
    let report = crate::effect_fact_http::apply_autonomy_outbox_page(outbox_bridge, page)?;
    let post_swarm_seq = outbox_bridge
        .last_swarm_settled_sequence(params.migration_id)
        .map_err(Box::new)?;
    let scope = OutboxPublishScope {
        publisher,
        workspace_id: params.workspace_id,
        after_sequence: params.after_sequence,
        prev_core_seq,
        prev_core_applied,
        prev_swarm_seq,
        post_swarm_seq,
    };
    Ok(summarize_and_publish_outbox_apply(&scope, page, &report))
}

fn summarize_and_publish_outbox_apply(
    scope: &OutboxPublishScope<'_>,
    page: &EffectFactOutboxResponse,
    report: &AutonomyOutboxApplyReport,
) -> SyncAutonomyOutboxResponse {
    let core_applied = report
        .core_progress
        .and_then(|progress| {
            usize::try_from(
                progress
                    .applied_count()
                    .saturating_sub(scope.prev_core_applied),
            )
            .ok()
        })
        .unwrap_or(0);
    let newly_applied_dag_entries = page
        .entries
        .iter()
        .filter(|entry| entry.sequence > scope.prev_core_seq)
        .filter_map(|entry| match &entry.fact {
            EffectFactWire::DagSettled { settlement_id, .. } => {
                Some((*settlement_id, entry.sequence))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let dag_settled_count = newly_applied_dag_entries.len();

    let newly_settled_swarms = report
        .swarm_settlements
        .iter()
        .filter(|receipt| receipt.sequence > scope.prev_swarm_seq)
        .collect::<Vec<_>>();
    let swarm_settled_count = newly_settled_swarms.len();
    let applied_count = core_applied.saturating_add(swarm_settled_count);
    let core_last = report.core_progress.map_or(
        scope.prev_core_seq,
        EffectFactConsumerProgress::last_sequence,
    );
    let last_sequence = scope
        .after_sequence
        .max(core_last)
        .max(scope.post_swarm_seq);

    for &(settlement_id, sequence) in &newly_applied_dag_entries {
        scope.publisher.publish_state_changed(
            RealtimeEventKind::SettlementProjected,
            settlement_id,
            sequence.max(1),
            Some(scope.workspace_id),
        );
    }
    for receipt in &newly_settled_swarms {
        scope.publisher.publish_state_changed(
            RealtimeEventKind::SettlementProjected,
            receipt.settlement_id,
            receipt.sequence.max(1),
            Some(scope.workspace_id),
        );
    }

    SyncAutonomyOutboxResponse {
        applied_count,
        dag_settled_count,
        swarm_settled_count,
        last_sequence,
    }
}

pub(super) fn should_use_forge_bridge(request: &DispatchSwarmTurnRequest) -> Option<&str> {
    request.forge_session_id.as_deref()
}

pub(super) fn map_coordinator_bridge_error<T>(
    error: CoordinatorAuthorityError,
) -> Result<SwarmReply<T>, ApiError> {
    match error {
        CoordinatorAuthorityError::Unavailable => Err(ApiError::Unavailable),
        CoordinatorAuthorityError::Denied => Ok(SwarmReply::DomainRejected(
            StatusCode::FORBIDDEN,
            SwarmErrorResponse::permanent("FORGE_BRIDGE_DENIED", error.to_string()),
        )),
        CoordinatorAuthorityError::Stale => Ok(SwarmReply::DomainRejected(
            StatusCode::CONFLICT,
            SwarmErrorResponse::permanent("STALE_REVISION", error.to_string()),
        )),
    }
}

const fn map_bridge_error_to_dispatch(error: CoordinatorAuthorityError) -> SwarmDispatchError {
    match error {
        CoordinatorAuthorityError::Unavailable => SwarmDispatchError::ForgeBridge("unavailable"),
        CoordinatorAuthorityError::Denied => SwarmDispatchError::ForgeBridge("denied"),
        CoordinatorAuthorityError::Stale => SwarmDispatchError::ForgeBridge("stale"),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::error::Error;
    use std::fs;
    use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use forge_backend::ops::effect_facts::wire::{
        EffectFactOutboxEntryWire, EffectFactOutboxResponse, EffectFactWire, ExecutionStateWire,
    };
    use forge_domain::{AuthenticatedPrincipal, DirectTokenId, WorkspaceId};
    use heterarchy_orchestration_operations::{
        AddSwarmMemberCommand, BrokerClusterConfig, CreateSwarmRunCommand,
        RecordSwarmConvergenceCommand, RecordSwarmVerdictCommand, ReviewVerdictOutcome,
        SwarmCommitOid, SwarmError, SwarmMemberIdentity, SwarmRoleKind, SwarmRunMode,
        SwarmTurnOutput, SwarmWorkspaceMode,
    };
    use heterarchy_orchestration_runtime::{OrchestrationRuntime, access::OperatorPolicy};
    use heterarchy_orchestration_sessions::{AgentProfileId, AgentSessionCatalog};
    use rusqlite::{Connection, params};
    use uuid::Uuid;

    use super::*;
    use crate::realtime::RealtimeHub;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    struct TempRuntimeDir(
        PathBuf,
        heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema,
    );

    impl TempRuntimeDir {
        fn new(label: &str) -> TestResult<Self> {
            let dir = std::env::temp_dir().join(format!(
                "bridge-unit-{label}-{}-{}",
                std::process::id(),
                Uuid::now_v7()
            ));
            fs::create_dir_all(&dir)?;
            let pg_schema =
                heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
            Ok(Self(dir, pg_schema))
        }

        fn database_url(&self) -> &str {
            self.1.database_url()
        }
    }

    impl Drop for TempRuntimeDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    type BrokerSessionOwners = Mutex<BTreeMap<String, (u64, String)>>;

    struct FakeSingleNodeBroker {
        broker_address: SocketAddr,
        operations_address: SocketAddr,
        _operations_guard: StdTcpListener,
        accept_task: JoinHandle<()>,
    }

    impl FakeSingleNodeBroker {
        async fn start() -> TestResult<Self> {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
            let broker_address = listener.local_addr()?;
            let operations_guard = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            let operations_address = operations_guard.local_addr()?;
            let owners: Arc<BrokerSessionOwners> = Arc::new(Mutex::new(BTreeMap::new()));
            let accept_task = tokio::spawn(async move {
                loop {
                    let Ok((socket, _)) = listener.accept().await else {
                        return;
                    };
                    let owners = Arc::clone(&owners);
                    tokio::spawn(async move {
                        let _ignored = handle_fake_broker_connection(socket, &owners).await;
                    });
                }
            });
            Ok(Self {
                broker_address,
                operations_address,
                _operations_guard: operations_guard,
                accept_task,
            })
        }

        fn cluster_config(&self) -> TestResult<BrokerClusterConfig> {
            Ok(BrokerClusterConfig::from_single_node(
                self.broker_address,
                self.operations_address,
            )?)
        }
    }

    impl Drop for FakeSingleNodeBroker {
        fn drop(&mut self) {
            self.accept_task.abort();
        }
    }

    async fn handle_fake_broker_connection(
        socket: TcpStream,
        owners: &BrokerSessionOwners,
    ) -> Result<(), std::io::Error> {
        let (read_half, mut write_half) = socket.into_split();
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        let Ok(envelope) = serde_json::from_str::<serde_json::Value>(&line) else {
            return Ok(());
        };
        let Some(reply) = evaluate_fake_broker_frame(&envelope, owners) else {
            return Ok(());
        };
        let mut encoded = reply.to_string();
        encoded.push('\n');
        write_half.write_all(encoded.as_bytes()).await?;
        write_half.flush().await?;
        write_half.shutdown().await
    }

    fn evaluate_fake_broker_frame(
        envelope: &serde_json::Value,
        owners: &BrokerSessionOwners,
    ) -> Option<serde_json::Value> {
        let request_id = envelope.get("request_id")?.as_str()?;
        match envelope.get("operation")?.as_str()? {
            "acquire_command_session_owner" => {
                let session_id = envelope.get("command_session_id")?.as_str()?;
                let expected_epoch = envelope.get("expected_owner_epoch")?.as_u64()?;
                let instance_id = envelope.get("owner_instance_id")?.as_str()?;
                let mut guard = match owners.lock() {
                    Ok(guard) => guard,
                    Err(poisoned) => poisoned.into_inner(),
                };
                let epoch = match guard.get(session_id).cloned() {
                    None => {
                        guard.insert(
                            session_id.to_owned(),
                            (expected_epoch, instance_id.to_owned()),
                        );
                        Some(expected_epoch)
                    }
                    Some((current_epoch, current_instance))
                        if current_instance == instance_id && current_epoch == expected_epoch =>
                    {
                        Some(current_epoch)
                    }
                    Some((current_epoch, _)) if current_epoch == expected_epoch => {
                        let advanced_epoch = current_epoch.saturating_add(1);
                        guard.insert(
                            session_id.to_owned(),
                            (advanced_epoch, instance_id.to_owned()),
                        );
                        Some(advanced_epoch)
                    }
                    Some(_) => None,
                };
                drop(guard);
                Some(match epoch {
                    Some(owner_epoch) => serde_json::json!({
                        "version": 3,
                        "request_id": request_id,
                        "ok": true,
                        "result": { "owner_epoch": owner_epoch },
                    }),
                    None => serde_json::json!({
                        "version": 3,
                        "request_id": request_id,
                        "ok": false,
                        "error": {
                            "code": "STALE_FENCE",
                            "message": "expected owner epoch mismatch",
                            "disposition": "rejected",
                        },
                    }),
                })
            }
            "authority.record" => {
                let revision = envelope.get("revision")?.as_u64()?;
                Some(serde_json::json!({
                    "version": 3,
                    "request_id": request_id,
                    "ok": true,
                    "result": { "recorded_revision": revision },
                }))
            }
            _ => None,
        }
    }

    fn exec_entry_wire(
        seq: u64,
        migration_id: Uuid,
        destination_id: Uuid,
        workspace_id: Uuid,
    ) -> EffectFactOutboxEntryWire {
        EffectFactOutboxEntryWire {
            sequence: seq,
            migration_id,
            destination_id,
            workspace_id,
            submitted_source_refs: None,
            fact: EffectFactWire::ExecutionTerminal {
                execution_id: Uuid::from_u128(0x900 + u128::from(seq)),
                activity_id: Uuid::from_u128(0x910),
                execution_revision: 1,
                state: ExecutionStateWire::Completed,
                observed_at_ms: 1_000 + i64::try_from(seq).unwrap_or(0),
                agent_id: Uuid::from_u128(0x920),
                agent_revision: 1,
                session_id: None,
                goal_id: Uuid::from_u128(0x930),
                goal_revision: 1,
                dag_revision: 1,
                node_id: Uuid::from_u128(0x940),
                node_revision: 1,
                verification: None,
            },
        }
    }

    fn dag_settled_entry_wire(
        seq: u64,
        migration_id: Uuid,
        destination_id: Uuid,
        workspace_id: Uuid,
        settlement_id: Uuid,
    ) -> EffectFactOutboxEntryWire {
        EffectFactOutboxEntryWire {
            sequence: seq,
            migration_id,
            destination_id,
            workspace_id,
            submitted_source_refs: None,
            fact: EffectFactWire::DagSettled {
                settlement_id,
                workspace_id,
                activity_id: Uuid::from_u128(0x910),
                goal_id: Uuid::from_u128(0x930),
                goal_revision: 1,
                dag_revision: 2,
                settled_file_count: 3,
                settled_tree_digest: "5a".repeat(32),
                coordinator_agent_id: Uuid::from_u128(0x920),
                coordinator_session_id: None,
                settled_at_ms: 1_500,
            },
        }
    }

    fn build_outbox_page(
        ws: Uuid,
        migration_id: Uuid,
        dest: Uuid,
        after: u64,
        entries: Vec<EffectFactOutboxEntryWire>,
    ) -> TestResult<EffectFactOutboxResponse> {
        let scope: forge_backend::ops::ScopeDto = serde_json::from_value(serde_json::json!({
            "workspace_id": ws,
            "workspace_revision": 1,
            "locator": {
                "location_id": Uuid::from_u128(0x888),
                "expected_revision": 1,
                "relative_root": "ws",
            }
        }))?;
        Ok(EffectFactOutboxResponse {
            scope,
            backend_id: Uuid::from_u128(0x889),
            migration_id,
            destination_id: dest,
            after,
            entries,
        })
    }

    #[test]
    fn outbox_sync_uses_per_call_core_delta_and_suppresses_replay_and_non_settlement_events()
    -> TestResult {
        let dir = TempRuntimeDir::new("outbox-delta")?;
        let principal =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x800)));
        let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?
            .with_operator_policy(OperatorPolicy::new(vec![principal])?);
        let ws = Uuid::from_u128(0x801);
        let migration_id = Uuid::from_u128(0x802);
        let dest = runtime.destination_id();
        let conn = Connection::open(dir.0.join("agent-operations.sqlite3"))?;
        conn.execute(
            "INSERT INTO ops_imports(migration_id,workspace_id,destination_id,source_revision,phase,next_cursor,page_count,record_count,import_digest,verified_pages,verify_digest) VALUES(?1,?2,?3,1,2,NULL,5,0,?4,5,?4)",
            params![migration_id.as_bytes(), ws.as_bytes(), dest.as_bytes(), [0_u8; 32].as_slice()],
        )?;
        drop(conn);

        let hub = Arc::new(RealtimeHub::new());
        let state = BackendState::new(runtime, Arc::clone(&hub));
        let bridge = state.autonomy_outbox.clone();
        let settlement_id = Uuid::from_u128(0x803);
        let page1 = build_outbox_page(
            ws,
            migration_id,
            dest,
            0,
            vec![
                exec_entry_wire(1, migration_id, dest, ws),
                dag_settled_entry_wire(2, migration_id, dest, ws, settlement_id),
            ],
        )?;
        let params = OutboxSyncParams {
            workspace_id: ws,
            migration_id,
            after_sequence: 0,
            limit: 64,
        };
        let first = apply_page_and_publish_events(
            &state.runtime,
            principal,
            &bridge,
            &state,
            params,
            &page1,
        )?;
        assert_eq!(first.applied_count, 2);
        assert_eq!(first.dag_settled_count, 1);
        assert_eq!(first.swarm_settled_count, 0);
        assert_eq!(first.last_sequence, 2);

        let replay = apply_page_and_publish_events(
            &state.runtime,
            principal,
            &bridge,
            &state,
            params,
            &page1,
        )?;
        assert_eq!(replay.applied_count, 0);
        assert_eq!(replay.dag_settled_count, 0);
        assert_eq!(replay.swarm_settled_count, 0);
        assert_eq!(replay.last_sequence, 2);

        let page2 = build_outbox_page(
            ws,
            migration_id,
            dest,
            2,
            vec![exec_entry_wire(3, migration_id, dest, ws)],
        )?;
        let third = apply_page_and_publish_events(
            &state.runtime,
            principal,
            &bridge,
            &state,
            OutboxSyncParams {
                after_sequence: 2,
                ..params
            },
            &page2,
        )?;
        assert_eq!(third.applied_count, 1);
        assert_eq!(third.dag_settled_count, 0);
        assert_eq!(third.last_sequence, 3);
        Ok(())
    }

    fn seed_aborted_candidate_ready_run(
        runtime: &OrchestrationRuntime,
        ws: WorkspaceId,
    ) -> TestResult<Uuid> {
        let run = runtime
            .create_swarm_run(&CreateSwarmRunCommand {
                request_id: Uuid::now_v7(),
                workspace_id: ws,
                title: "Aborted Candidate".to_owned(),
                mode: SwarmRunMode::Standalone,
                max_members: 8,
                max_spawn_depth: 2,
                max_total_turns: 32,
                required_verifier_quorum: 1,
                allow_worker_all_mention: false,
                excluded_models: std::collections::BTreeSet::new(),
                baseline_commit_oid: SwarmCommitOid::new("1".repeat(40))?,
                baseline_tree_blake3: [0x11; 32],
                created_at_ms: 100,
            })?
            .map_err(|e| format!("create: {e}"))?;
        let author = runtime
            .add_swarm_member(&AddSwarmMemberCommand {
                member_id: Uuid::from_u128(0x852),
                workspace_id: ws,
                swarm_run_id: run.swarm_run_id(),
                roster_name: "author".to_owned(),
                role_kind: SwarmRoleKind::Worker,
                parent_member_id: None,
                workspace_mode: SwarmWorkspaceMode::Share,
                worktree_path: None,
                identity: SwarmMemberIdentity::new(
                    AgentProfileId::from_uuid(Uuid::from_u128(0x860))?,
                    Uuid::from_u128(0x861),
                    AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(
                        0x862,
                    ))),
                )?,
                initial_channels: Vec::new(),
                added_at_ms: 110,
            })?
            .map_err(|e| format!("add author: {e}"))?;
        let verifier = runtime
            .add_swarm_member(&AddSwarmMemberCommand {
                member_id: Uuid::from_u128(0x853),
                workspace_id: ws,
                swarm_run_id: run.swarm_run_id(),
                roster_name: "verifier".to_owned(),
                role_kind: SwarmRoleKind::Verifier,
                parent_member_id: None,
                workspace_mode: SwarmWorkspaceMode::Inherit,
                worktree_path: None,
                identity: SwarmMemberIdentity::new(
                    AgentProfileId::from_uuid(Uuid::from_u128(0x870))?,
                    Uuid::from_u128(0x871),
                    AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(
                        0x872,
                    ))),
                )?,
                initial_channels: Vec::new(),
                added_at_ms: 120,
            })?
            .map_err(|e| format!("add verifier: {e}"))?;
        let _ = (
            author.last_output_commit_oid(),
            SwarmTurnOutput {
                commit_oid: SwarmCommitOid::new("2".repeat(40))?,
                tree_blake3: [0x22; 32],
            },
        );
        runtime
            .record_swarm_convergence_candidate(&RecordSwarmConvergenceCommand {
                workspace_id: ws,
                swarm_run_id: run.swarm_run_id(),
                converged_commit_oid: SwarmCommitOid::new("3".repeat(40))?,
                converged_tree_blake3: [0x33; 32],
                converged_diff_digest: [0x44; 32],
                recorded_at_ms: 150,
            })?
            .map_err(|e| format!("converge: {e}"))?;
        runtime
            .record_swarm_verdict(&RecordSwarmVerdictCommand {
                request_id: Uuid::now_v7(),
                workspace_id: ws,
                swarm_run_id: run.swarm_run_id(),
                panel_id: None,
                verifier_member_id: verifier.member_id(),
                outcome: ReviewVerdictOutcome::Accepted,
                reviewed_diff_digest: [0x44; 32],
                rationale: "ok".to_owned(),
                recorded_at_ms: 160,
            })?
            .map_err(|e| format!("verdict: {e}"))?;
        runtime
            .abort_swarm_run(ws, run.swarm_run_id(), 170)?
            .map_err(|e| format!("abort: {e}"))?;
        Ok(run.swarm_run_id())
    }

    #[tokio::test]
    async fn settle_preflight_and_converge_reject_aborted_candidate_ready_run() -> TestResult {
        let dir = TempRuntimeDir::new("aborted-preflight")?;
        let principal =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x850)));
        let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?
            .with_operator_policy(OperatorPolicy::new(vec![principal])?);
        let ws = WorkspaceId::from_uuid(Uuid::from_u128(0x851));
        let run_id = seed_aborted_candidate_ready_run(&runtime, ws)?;

        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
        let preflight = verify_settle_preflight(&state, principal, ws, run_id, Uuid::now_v7())
            .await
            .map_err(|e| format!("preflight api err: {e:?}"))?;
        assert!(matches!(
            preflight,
            Err(SwarmError::InvalidStateTransition(_))
        ));
        let conv = resolve_convergence_candidates(&state, principal, ws, run_id, Vec::new())
            .await
            .map_err(|e| format!("converge api err: {e:?}"))?;
        assert!(matches!(conv, Err(SwarmError::InvalidStateTransition(_))));
        Ok(())
    }

    struct VarTmpForgeRoot(PathBuf);

    impl VarTmpForgeRoot {
        fn new(label: &str) -> TestResult<Self> {
            use std::os::unix::fs::PermissionsExt;
            let base = std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
                .map(PathBuf::from)
                .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
                .unwrap_or_else(|| PathBuf::from("/var/tmp"));
            let raw = base.join(format!(
                "heterarchy-forge-{label}-{}-{}",
                std::process::id(),
                Uuid::now_v7()
            ));
            fs::create_dir_all(&raw)?;
            fs::set_permissions(&raw, fs::Permissions::from_mode(0o700))?;
            Ok(Self(raw.canonicalize()?))
        }
    }

    impl Drop for VarTmpForgeRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn test_member_identity(seed: u128) -> TestResult<SwarmMemberIdentity> {
        Ok(SwarmMemberIdentity::new(
            AgentProfileId::from_uuid(Uuid::from_u128(seed))?,
            Uuid::from_u128(seed + 1),
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(
                seed + 2,
            ))),
        )?)
    }

    #[test]
    fn forge_materialize_hybrid_wire_rejects_unknown_fields_and_invalid_goal_revision() {
        let unknown_json = r#"{
            "requestId": "0196ed00-0000-7000-8000-000000000010",
            "sessionId": "0196ed00-0000-7000-8000-000000000011",
            "activityId": "0196ed00-0000-7000-8000-000000000012",
            "expectedGoalRevision": 1,
            "unexpectedField": true
        }"#;
        assert!(serde_json::from_str::<ForgeMaterializeHybridRequest>(unknown_json).is_err());

        let invalid_rev = ForgeMaterializeHybridRequest {
            request_id: Uuid::now_v7().to_string(),
            session_id: Uuid::now_v7().to_string(),
            activity_id: Uuid::now_v7().to_string(),
            expected_goal_revision: 0,
            purge_ephemeral: false,
        };
        assert!(matches!(
            parse_forge_materialize_hybrid_request(&invalid_rev),
            Err(ApiError::Runtime(RuntimeError::InvalidInput))
        ));
    }

    struct HybridPreflightSeed {
        standalone_run: Uuid,
        hybrid_run: Uuid,
        verifier_member: Uuid,
        goal_id: forge_domain::GoalId,
        node_id: forge_domain::DagNodeId,
    }

    fn seed_hybrid_preflight_runs(
        runtime: &OrchestrationRuntime,
        ws: WorkspaceId,
    ) -> TestResult<HybridPreflightSeed> {
        let standalone = runtime
            .create_swarm_run(&CreateSwarmRunCommand {
                request_id: Uuid::now_v7(),
                workspace_id: ws,
                title: "Standalone".to_owned(),
                mode: SwarmRunMode::Standalone,
                max_members: 4,
                max_spawn_depth: 2,
                max_total_turns: 16,
                required_verifier_quorum: 1,
                allow_worker_all_mention: false,
                excluded_models: std::collections::BTreeSet::new(),
                baseline_commit_oid: SwarmCommitOid::new("1".repeat(40))?,
                baseline_tree_blake3: [0x11; 32],
                created_at_ms: 100,
            })?
            .map_err(|e| format!("create standalone: {e}"))?;

        let goal_id = forge_domain::GoalId::from_uuid(Uuid::from_u128(0x960));
        let node_id = forge_domain::DagNodeId::from_uuid(Uuid::from_u128(0x961));
        let hybrid = runtime
            .create_swarm_run(&CreateSwarmRunCommand {
                request_id: Uuid::now_v7(),
                workspace_id: ws,
                title: "Hybrid".to_owned(),
                mode: SwarmRunMode::DagNodeHybrid {
                    goal_id,
                    dag_revision: forge_domain::DagRevisionNumber::INITIAL,
                    node_id,
                    declared_write_manifest_blake3: [0x22; 32],
                },
                max_members: 4,
                max_spawn_depth: 2,
                max_total_turns: 16,
                required_verifier_quorum: 1,
                allow_worker_all_mention: false,
                excluded_models: std::collections::BTreeSet::new(),
                baseline_commit_oid: SwarmCommitOid::new("1".repeat(40))?,
                baseline_tree_blake3: [0x11; 32],
                created_at_ms: 100,
            })?
            .map_err(|e| format!("create hybrid: {e}"))?;

        let _worker = runtime
            .add_swarm_member(&AddSwarmMemberCommand {
                member_id: Uuid::from_u128(0x952),
                workspace_id: ws,
                swarm_run_id: hybrid.swarm_run_id(),
                roster_name: "author".to_owned(),
                role_kind: SwarmRoleKind::Worker,
                parent_member_id: None,
                workspace_mode: SwarmWorkspaceMode::Share,
                worktree_path: None,
                identity: test_member_identity(0x968)?,
                initial_channels: Vec::new(),
                added_at_ms: 105,
            })?
            .map_err(|e| format!("add worker: {e}"))?;

        let verifier = runtime
            .add_swarm_member(&AddSwarmMemberCommand {
                member_id: Uuid::from_u128(0x953),
                workspace_id: ws,
                swarm_run_id: hybrid.swarm_run_id(),
                roster_name: "verifier".to_owned(),
                role_kind: SwarmRoleKind::Verifier,
                parent_member_id: None,
                workspace_mode: SwarmWorkspaceMode::Inherit,
                worktree_path: None,
                identity: test_member_identity(0x970)?,
                initial_channels: Vec::new(),
                added_at_ms: 110,
            })?
            .map_err(|e| format!("add verifier: {e}"))?;

        Ok(HybridPreflightSeed {
            standalone_run: standalone.swarm_run_id(),
            hybrid_run: hybrid.swarm_run_id(),
            verifier_member: verifier.member_id(),
            goal_id,
            node_id,
        })
    }

    #[tokio::test]
    async fn hybrid_materialize_preflight_enforces_mode_state_and_verifier_quorum() -> TestResult {
        let dir = TempRuntimeDir::new("hybrid-preflight")?;
        let principal =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x950)));
        let runtime = OrchestrationRuntime::open(&dir.0, dir.database_url())?
            .with_operator_policy(OperatorPolicy::new(vec![principal])?);
        let ws = WorkspaceId::from_uuid(Uuid::from_u128(0x951));
        let seeded = seed_hybrid_preflight_runs(&runtime, ws)?;
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));

        let standalone_res =
            verify_hybrid_materialize_preflight(&state, principal, ws, seeded.standalone_run)
                .await
                .map_err(|e| format!("standalone preflight api err: {e:?}"))?;
        assert!(matches!(
            standalone_res,
            Err(SwarmError::InvalidStateTransition(_))
        ));

        let active_hybrid =
            verify_hybrid_materialize_preflight(&state, principal, ws, seeded.hybrid_run)
                .await
                .map_err(|e| format!("active hybrid preflight api err: {e:?}"))?;
        assert!(matches!(
            active_hybrid,
            Err(SwarmError::InvalidStateTransition(_))
        ));

        state
            .runtime
            .record_swarm_convergence_candidate(&RecordSwarmConvergenceCommand {
                workspace_id: ws,
                swarm_run_id: seeded.hybrid_run,
                converged_commit_oid: SwarmCommitOid::new("3".repeat(40))?,
                converged_tree_blake3: [0x33; 32],
                converged_diff_digest: [0x44; 32],
                recorded_at_ms: 120,
            })?
            .map_err(|e| format!("converge hybrid: {e}"))?;

        let unverified =
            verify_hybrid_materialize_preflight(&state, principal, ws, seeded.hybrid_run)
                .await
                .map_err(|e| format!("unverified preflight api err: {e:?}"))?;
        assert!(matches!(unverified, Err(SwarmError::ReviewNotAccepted)));

        state
            .runtime
            .record_swarm_verdict(&RecordSwarmVerdictCommand {
                request_id: Uuid::now_v7(),
                workspace_id: ws,
                swarm_run_id: seeded.hybrid_run,
                panel_id: None,
                verifier_member_id: seeded.verifier_member,
                outcome: ReviewVerdictOutcome::Accepted,
                reviewed_diff_digest: [0x44; 32],
                rationale: "verified hybrid candidate".to_owned(),
                recorded_at_ms: 130,
            })?
            .map_err(|e| format!("record verdict: {e}"))?;

        let ready_preflight =
            verify_hybrid_materialize_preflight(&state, principal, ws, seeded.hybrid_run)
                .await
                .map_err(|e| format!("ready preflight api err: {e:?}"))?
                .map_err(|e| format!("ready preflight domain err: {e}"))?;
        assert_eq!(ready_preflight.goal_id, seeded.goal_id.into_uuid());
        assert_eq!(ready_preflight.dag_revision, 1);
        assert_eq!(ready_preflight.node_id, seeded.node_id.into_uuid());
        assert_eq!(ready_preflight.converged_diff_digest, [0x44; 32]);
        assert_eq!(ready_preflight.gate.accepted_count(), 1);
        Ok(())
    }

    struct InitializedForgeWorkspace {
        scratch: VarTmpForgeRoot,
        workspace_root: PathBuf,
        scope: forge_control::ResolvedWorkspaceScope,
        client: forge_control::ForgeControlClient,
        worker: forge_control::ForgeControlWorker,
        freeze: forge_persistence::AgentOperationsFreeze,
    }

    struct ClaimedHybridCoordinator {
        activity_id: forge_domain::ActivityId,
        session_id: forge_domain::AgentSessionId,
        actor: forge_domain::ActivityCoordinatorActor,
    }

    struct SeededHybridForge {
        _scratch: VarTmpForgeRoot,
        workspace_root: PathBuf,
        scope: forge_control::ResolvedWorkspaceScope,
        client: forge_control::ForgeControlClient,
        worker: forge_control::ForgeControlWorker,
        activity_id: forge_domain::ActivityId,
        session_id: forge_domain::AgentSessionId,
        goal_id: forge_domain::GoalId,
        goal_revision: i64,
        dag_revision: forge_domain::DagRevisionNumber,
        node_id: forge_domain::DagNodeId,
        node_worktree: PathBuf,
    }

    fn init_hybrid_forge_workspace(destination_id: Uuid) -> TestResult<InitializedForgeWorkspace> {
        use forge_control::{ForgeControl, ForgeControlWorker};
        use forge_domain::{
            EstablishWorkspace, LocationId, LocationRevision, TimestampMillis, WorkspaceRoot,
        };
        use forge_persistence::{AgentOperationsFreezeRequest, GlobalRegistry, WorkspaceStore};
        use forge_workspace::{LocationService, WorkspaceStateLayout};

        let scratch = VarTmpForgeRoot::new("hybrid-bridge")?;
        let location_root = scratch.0.join("location");
        let workspace_root = location_root.join("workspace-0");
        fs::create_dir_all(&workspace_root)?;
        fs::write(workspace_root.join("README.md"), "baseline\n")?;

        let registry_path = scratch.0.join("registry.sqlite3");
        let location_id = LocationId::from_uuid(Uuid::now_v7());
        let ws_id = WorkspaceId::from_uuid(Uuid::now_v7());
        let mut locations = LocationService::new(GlobalRegistry::open(&registry_path)?);
        let location = locations.register_selected_path(
            location_id,
            "hybrid-bridge-loc",
            &location_root,
            TimestampMillis::new(1)?,
        )?;
        drop(locations);

        let layout = WorkspaceStateLayout::initialize(&workspace_root)?;
        let establish = EstablishWorkspace::new(
            ws_id,
            location.id(),
            WorkspaceRoot::from_canonical(layout.workspace_root().to_path_buf())?,
            layout.root_fingerprint()?,
            TimestampMillis::new(2)?,
        );
        let mut store = WorkspaceStore::open(&layout, &establish)?;
        let freeze = store.freeze_agent_operations(&AgentOperationsFreezeRequest::new(
            Uuid::now_v7(),
            destination_id,
            TimestampMillis::new(5)?,
        )?)?;
        drop(store);

        let control = ForgeControl::new(GlobalRegistry::open(&registry_path)?)
            .with_node_worktrees_root(scratch.0.join("node-worktrees"))
            .with_swarm_worktrees_root(scratch.0.join("swarm-worktrees"));
        let (client, worker) = ForgeControlWorker::start(control)?;
        let locator = client
            .workspace_discover(location_id, LocationRevision::INITIAL)?
            .into_iter()
            .find(|entry| entry.display_name() == "workspace-0")
            .ok_or("workspace-0 discovery missing")?
            .locator()
            .clone();
        let scope = client.resolve_workspace(location_id, LocationRevision::INITIAL, locator)?;

        Ok(InitializedForgeWorkspace {
            scratch,
            workspace_root,
            scope,
            client,
            worker,
            freeze,
        })
    }

    fn claim_hybrid_forge_coordinator(
        forge: &InitializedForgeWorkspace,
        principal: AuthenticatedPrincipal,
    ) -> TestResult<ClaimedHybridCoordinator> {
        use forge_control::{
            AgentBindingActivateRequest, AgentBindingReserveRequest,
            AgentOperationsDelegationRequest, CoordinatorClaimRequest,
        };
        use forge_domain::{
            ActivityCoordinatorActor, ActivityId, AgentDeclaredRole, AgentDisplayName,
            AgentInstanceId, AgentSessionId, AgentSessionOpenRequestId, AgentTransportKind,
            OpenAgentSession, RuntimeInstanceId, TimestampMillis,
        };
        use forge_persistence::{AgentBindingActivationRequest, AgentBindingReservationRequest};

        let activity_id = ActivityId::from_uuid(Uuid::now_v7());
        let session_id = AgentSessionId::from_uuid(Uuid::now_v7());
        let agent_id = AgentInstanceId::from_uuid(Uuid::now_v7());
        let _ = forge.client.bootstrap_activity(
            forge.scope.clone(),
            activity_id,
            RuntimeInstanceId::from_uuid(Uuid::now_v7()),
            TimestampMillis::new(10)?,
            TimestampMillis::new(600_000)?,
        )?;
        let _ = forge.client.agent_session_open(OpenAgentSession::new(
            session_id,
            AgentSessionOpenRequestId::from_uuid(Uuid::now_v7()),
            principal,
            TimestampMillis::new(11)?,
        ))?;

        let req_id = Uuid::now_v7();
        let reservation = AgentBindingReservationRequest::new(
            req_id,
            activity_id,
            agent_id,
            session_id,
            principal,
            TimestampMillis::new(12)?,
        )?;
        let _ = forge
            .client
            .reserve_agent_binding(AgentBindingReserveRequest {
                scope: forge.scope.clone(),
                freeze: forge.freeze.clone(),
                reservation,
                observed_at: TimestampMillis::new(13)?,
            })?;
        let delegation =
            forge
                .client
                .delegate_agent_operations(AgentOperationsDelegationRequest {
                    scope: forge.scope.clone(),
                    freeze: forge.freeze.clone(),
                    manifest_digest: [0xA1; 32],
                    observed_at: TimestampMillis::new(15)?,
                })?;
        let activation = AgentBindingActivationRequest::new(
            req_id,
            [0xA2; 32],
            AgentDisplayName::new("hybrid-coord".to_owned())?,
            AgentDeclaredRole::new("coordinator".to_owned())?,
            AgentTransportKind::StreamableHttp,
        )?;
        let _ = forge
            .client
            .activate_agent_binding(AgentBindingActivateRequest {
                scope: forge.scope.clone(),
                delegation,
                activation,
                session_id,
                principal,
                observed_at: TimestampMillis::new(16)?,
            })?;
        let claimed = forge
            .client
            .activity_coordinator_claim(CoordinatorClaimRequest {
                session_id,
                scope: forge.scope.clone(),
                activity_id,
                agent_id,
                principal,
                observed_at: TimestampMillis::new(17)?,
            })?;
        let actor = ActivityCoordinatorActor::new(
            forge.scope.workspace_id(),
            activity_id,
            claimed.agent_id(),
            claimed.revision(),
            principal,
            session_id,
        );
        Ok(ClaimedHybridCoordinator {
            activity_id,
            session_id,
            actor,
        })
    }

    fn start_hybrid_forge_dag_node(
        forge: &InitializedForgeWorkspace,
        coord: &ClaimedHybridCoordinator,
        principal: AuthenticatedPrincipal,
    ) -> TestResult<(
        forge_domain::GoalId,
        i64,
        forge_domain::DagRevisionNumber,
        forge_domain::DagNodeId,
        PathBuf,
    )> {
        use forge_control::{AgentDagPlanCommitRequest, DagNodeStartRequest};
        use forge_domain::{
            AgentDagDraft, AgentDagPlanRequest, AgentDagPlanRequestId, AgentWorkUpdateId,
            AgentWorkUpdateSequence, DagAcceptanceCriterion, DagNodeDefinition, DagNodeId,
            DagNodeObjective, DagNodeOrdinal, DagNodeRevision, DagNodeTitle, DagRevision,
            DagRevisionId, DagRevisionNumber, GoalAttribution, GoalContract, GoalId, GoalObjective,
            GoalStatement, RegisteredDagNode, RegisteredGoal, TimestampMillis,
        };

        let goal = RegisteredGoal::create(
            GoalId::from_uuid(Uuid::now_v7()),
            forge.scope.workspace_id(),
            coord.activity_id,
            GoalContract::new(
                GoalObjective::new("Hybrid Swarm Materialize".to_owned())?,
                vec![GoalStatement::new(
                    "Materialize converged candidate".to_owned(),
                )?],
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            )?,
            TimestampMillis::new(18)?,
        );
        let _ = forge
            .client
            .goal_create(forge.scope.clone(), coord.actor, goal.clone())?;
        let node_id = DagNodeId::from_uuid(Uuid::now_v7());
        let def = DagNodeDefinition::new(
            node_id,
            DagNodeOrdinal::new(0)?,
            DagNodeTitle::new("Hybrid Node".to_owned())?,
            DagNodeObjective::new("Materialize hybrid candidate".to_owned())?,
            vec![DagAcceptanceCriterion::new("File materialized".to_owned())?],
        )?;
        let dag_revision = DagRevisionNumber::INITIAL;
        let revision = DagRevision::new(
            DagRevisionId::from_uuid(Uuid::now_v7()),
            goal.id(),
            goal.revision(),
            dag_revision,
            None,
            vec![def.clone()],
            Vec::new(),
            TimestampMillis::new(19)?,
        )?;
        let nodes = vec![RegisteredDagNode::create(
            goal.id(),
            dag_revision,
            def,
            TimestampMillis::new(19)?,
        )];
        let draft = AgentDagDraft::new(revision, nodes, Vec::new())?;
        let plan_request = AgentDagPlanRequest::new(
            AgentDagPlanRequestId::from_uuid(Uuid::now_v7()),
            coord.actor,
            GoalAttribution::new(goal.id(), goal.revision()),
            None,
            None,
            draft,
            AgentWorkUpdateId::from_uuid(Uuid::now_v7()),
            AgentWorkUpdateSequence::INITIAL,
            TimestampMillis::new(19)?,
        );
        let _ = forge
            .client
            .agent_dag_plan_commit(AgentDagPlanCommitRequest {
                scope: forge.scope.clone(),
                request: plan_request,
            })?;
        let _ = forge.client.dag_node_start(DagNodeStartRequest {
            scope: forge.scope.clone(),
            activity_id: coord.activity_id,
            session_id: coord.session_id,
            principal,
            goal_id: goal.id(),
            expected_goal_revision: goal.revision(),
            expected_dag_revision: dag_revision,
            node_id,
            expected_revision: DagNodeRevision::INITIAL,
            observed_at: TimestampMillis::new(20)?,
        })?;
        let node_receipt = forge
            .client
            .dag_node_workspace(forge.scope.clone(), goal.id(), dag_revision, node_id)?
            .ok_or("missing hybrid DAG node worktree")?;

        Ok((
            goal.id(),
            goal.revision().get(),
            dag_revision,
            node_id,
            node_receipt.worktree_path().to_path_buf(),
        ))
    }

    fn seed_hybrid_forge_workspace(
        principal: AuthenticatedPrincipal,
        destination_id: Uuid,
    ) -> TestResult<SeededHybridForge> {
        let forge = init_hybrid_forge_workspace(destination_id)?;
        let coord = claim_hybrid_forge_coordinator(&forge, principal)?;
        let (goal_id, goal_revision, dag_revision, node_id, node_worktree) =
            start_hybrid_forge_dag_node(&forge, &coord, principal)?;

        Ok(SeededHybridForge {
            _scratch: forge.scratch,
            workspace_root: forge.workspace_root,
            scope: forge.scope,
            client: forge.client,
            worker: forge.worker,
            activity_id: coord.activity_id,
            session_id: coord.session_id,
            goal_id,
            goal_revision,
            dag_revision,
            node_id,
            node_worktree,
        })
    }

    struct HybridRunParticipants {
        run_id: Uuid,
        worker_id: Uuid,
        verifier_id: Uuid,
        run_mode: SwarmRunMode,
    }

    fn seed_orchestration_hybrid_run(
        runtime: &OrchestrationRuntime,
        seeded: &SeededHybridForge,
    ) -> TestResult<HybridRunParticipants> {
        let ws = seeded.scope.workspace_id();
        let run_mode = SwarmRunMode::DagNodeHybrid {
            goal_id: seeded.goal_id,
            dag_revision: seeded.dag_revision,
            node_id: seeded.node_id,
            declared_write_manifest_blake3: [0x77; 32],
        };
        let run = runtime
            .create_swarm_run(&CreateSwarmRunCommand {
                request_id: Uuid::now_v7(),
                workspace_id: ws,
                title: "Hybrid Materialize Run".to_owned(),
                mode: run_mode,
                max_members: 4,
                max_spawn_depth: 2,
                max_total_turns: 16,
                required_verifier_quorum: 1,
                allow_worker_all_mention: false,
                excluded_models: std::collections::BTreeSet::new(),
                baseline_commit_oid: SwarmCommitOid::new("1".repeat(40))?,
                baseline_tree_blake3: [0x11; 32],
                created_at_ms: 100,
            })?
            .map_err(|e| format!("create run: {e}"))?;
        let worker_id = Uuid::from_u128(0x982);
        let _worker = runtime
            .add_swarm_member(&AddSwarmMemberCommand {
                member_id: worker_id,
                workspace_id: ws,
                swarm_run_id: run.swarm_run_id(),
                roster_name: "hybrid-worker".to_owned(),
                role_kind: SwarmRoleKind::Worker,
                parent_member_id: None,
                workspace_mode: SwarmWorkspaceMode::Share,
                worktree_path: None,
                identity: test_member_identity(0x990)?,
                initial_channels: Vec::new(),
                added_at_ms: 110,
            })?
            .map_err(|e| format!("add worker: {e}"))?;
        let verifier_id = Uuid::from_u128(0x983);
        let _verifier = runtime
            .add_swarm_member(&AddSwarmMemberCommand {
                member_id: verifier_id,
                workspace_id: ws,
                swarm_run_id: run.swarm_run_id(),
                roster_name: "hybrid-verifier".to_owned(),
                role_kind: SwarmRoleKind::Verifier,
                parent_member_id: None,
                workspace_mode: SwarmWorkspaceMode::Inherit,
                worktree_path: None,
                identity: test_member_identity(0x9A0)?,
                initial_channels: Vec::new(),
                added_at_ms: 115,
            })?
            .map_err(|e| format!("add verifier: {e}"))?;

        Ok(HybridRunParticipants {
            run_id: run.swarm_run_id(),
            worker_id,
            verifier_id,
            run_mode,
        })
    }

    async fn converge_and_verify_hybrid_candidate(
        runtime: &OrchestrationRuntime,
        authority: &CoordinatorAuthority,
        seeded: &SeededHybridForge,
        participants: &HybridRunParticipants,
        principal: AuthenticatedPrincipal,
    ) -> TestResult {
        let ws = seeded.scope.workspace_id();
        let slots = Arc::new(tokio::sync::Semaphore::new(4));

        let provisioned = authority
            .swarm_workspace_provision(
                ForgeSwarmProvisionInput {
                    workspace_id: ws.into_uuid(),
                    session_id: seeded.session_id.into_uuid(),
                    principal,
                    swarm_run_id: participants.run_id,
                    member_id: participants.worker_id,
                    mode: SwarmWorkspaceMode::Share,
                    run_mode: participants.run_mode,
                    candidate_commit_oid: None,
                    observed_at_ms: 120,
                },
                Arc::clone(&slots).acquire_owned().await?,
            )
            .await?;
        fs::write(
            provisioned.worktree.as_path().join("hybrid_worker.txt"),
            "hybrid converged output\n",
        )?;
        let _captured = authority
            .swarm_member_capture(
                ForgeSwarmCaptureInput {
                    workspace_id: ws.into_uuid(),
                    session_id: seeded.session_id.into_uuid(),
                    principal,
                    swarm_run_id: participants.run_id,
                    member_id: participants.worker_id,
                    captured_at_ms: 125,
                },
                Arc::clone(&slots).acquire_owned().await?,
            )
            .await?;
        let ForgeSwarmConvergeBridgeOutcome::Converged {
            converged_commit_oid,
            converged_tree_blake3,
            converged_diff_digest,
            ..
        } = authority
            .swarm_converge(
                ForgeSwarmConvergeInput {
                    workspace_id: ws.into_uuid(),
                    session_id: seeded.session_id.into_uuid(),
                    principal,
                    swarm_run_id: participants.run_id,
                    candidates: vec![SwarmConvergenceCandidate {
                        member_id: SwarmMemberId::from_uuid(participants.worker_id),
                        expected_output_commit_oid: None,
                        expected_diff_digest: None,
                    }],
                    observed_at_ms: 130,
                },
                Arc::clone(&slots).acquire_owned().await?,
            )
            .await?
        else {
            return Err("expected hybrid convergence outcome".into());
        };

        runtime
            .record_swarm_convergence_candidate(&RecordSwarmConvergenceCommand {
                workspace_id: ws,
                swarm_run_id: participants.run_id,
                converged_commit_oid,
                converged_tree_blake3,
                converged_diff_digest,
                recorded_at_ms: 135,
            })?
            .map_err(|e| format!("record candidate: {e}"))?;
        runtime
            .record_swarm_verdict(&RecordSwarmVerdictCommand {
                request_id: Uuid::now_v7(),
                workspace_id: ws,
                swarm_run_id: participants.run_id,
                panel_id: None,
                verifier_member_id: participants.verifier_id,
                outcome: ReviewVerdictOutcome::Accepted,
                reviewed_diff_digest: converged_diff_digest,
                rationale: "hybrid diff verified".to_owned(),
                recorded_at_ms: 140,
            })?
            .map_err(|e| format!("record verdict: {e}"))?;
        Ok(())
    }

    #[tokio::test]
    async fn forge_materialize_hybrid_handler_materializes_into_dag_node_worktree() -> TestResult {
        let dir = TempRuntimeDir::new("hybrid-handler")?;
        let principal =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x980)));
        let runtime = Arc::new(
            OrchestrationRuntime::open(&dir.0, dir.database_url())?
                .with_operator_policy(OperatorPolicy::new(vec![principal])?),
        );
        let mut seeded = seed_hybrid_forge_workspace(principal, runtime.destination_id())?;
        let ws = seeded.scope.workspace_id();
        let participants = seed_orchestration_hybrid_run(&runtime, &seeded)?;
        let authority =
            CoordinatorAuthority::new(seeded.client.clone(), vec![seeded.scope.clone()])?;
        converge_and_verify_hybrid_candidate(
            &runtime,
            &authority,
            &seeded,
            &participants,
            principal,
        )
        .await?;

        let state_without_authority =
            BackendState::new_shared(Arc::clone(&runtime), Arc::new(RealtimeHub::new()));
        let settlement_id = Uuid::now_v7();
        let request = ForgeMaterializeHybridRequest {
            request_id: settlement_id.to_string(),
            session_id: seeded.session_id.into_uuid().to_string(),
            activity_id: seeded.activity_id.into_uuid().to_string(),
            expected_goal_revision: seeded.goal_revision,
            purge_ephemeral: true,
        };
        let unavailable = forge_materialize_hybrid(
            State(state_without_authority.clone()),
            Path((ws.into_uuid().to_string(), participants.run_id.to_string())),
            Extension(principal),
            Json(request.clone()),
        )
        .await;
        assert!(matches!(unavailable, Err(ApiError::Unavailable)));

        let mut state =
            BackendState::new_shared(Arc::clone(&runtime), Arc::new(RealtimeHub::new()));
        state.coordinator_authority = Some(authority);
        let reply = forge_materialize_hybrid(
            State(state.clone()),
            Path((ws.into_uuid().to_string(), participants.run_id.to_string())),
            Extension(principal),
            Json(request),
        )
        .await
        .map_err(|e| format!("forge_materialize_hybrid api err: {e:?}"))?;

        let SwarmReply::Success(status, response) = reply else {
            return Err("expected Success reply from forge_materialize_hybrid".into());
        };
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response.settlement_id, settlement_id);
        assert_eq!(response.goal_id, seeded.goal_id.into_uuid());
        assert_eq!(response.dag_revision, seeded.dag_revision.get());
        assert_eq!(response.node_id, seeded.node_id.into_uuid());
        assert_eq!(response.run.state, "CANDIDATE_READY");
        assert!(response.purged_ephemeral);
        assert!(response.settled_file_count >= 1);
        assert!(
            response
                .upserted_paths
                .iter()
                .any(|path| path == "hybrid_worker.txt")
        );
        assert_eq!(
            fs::read_to_string(seeded.node_worktree.join("hybrid_worker.txt"))?,
            "hybrid converged output\n"
        );
        assert!(!seeded.workspace_root.join("hybrid_worker.txt").exists());
        let stored_run = runtime
            .get_swarm_run(ws, participants.run_id)?
            .map_err(|e| format!("read run: {e}"))?
            .ok_or("missing hybrid run")?;
        assert_eq!(stored_run.state(), SwarmRunState::CandidateReady);

        state_without_authority.stop_admission();
        state_without_authority.drain().await;
        state.stop_admission();
        state.drain().await;
        seeded.worker.shutdown()?;
        Ok(())
    }

    fn hybrid_create_request(
        seeded: &SeededHybridForge,
        baseline_member_id: Uuid,
    ) -> crate::wire::swarm::ForgeCreateSwarmRunRequest {
        let scope = crate::wire::WorkspaceQueryScope {
            workspace_id: seeded.scope.workspace_id().into_uuid(),
            location_id: seeded.scope.locator().location_id().into_uuid(),
            location_revision: seeded.scope.locator().expected_revision().get(),
            workspace_revision: seeded.scope.workspace_revision().get(),
            locator: seeded.scope.locator().encode(),
        };
        let mode = SwarmRunMode::DagNodeHybrid {
            goal_id: seeded.goal_id,
            dag_revision: seeded.dag_revision,
            node_id: seeded.node_id,
            declared_write_manifest_blake3: [0x31; 32],
        };
        let request_id = Uuid::now_v7();
        crate::wire::swarm::ForgeCreateSwarmRunRequest {
            request_id: request_id.to_string(),
            title: "Forge-backed Swarm".to_owned(),
            mode: crate::wire::swarm::SwarmRunModeWire::from_domain(mode),
            max_members: 8,
            max_spawn_depth: 2,
            max_total_turns: 64,
            required_verifier_quorum: 1,
            allow_worker_all_mention: false,
            scope,
            forge_session_id: seeded.session_id.into_uuid().to_string(),
            baseline_member_id: baseline_member_id.to_string(),
            excluded_models: Vec::new(),
        }
    }

    fn assert_forge_baseline(
        seeded: &SeededHybridForge,
        baseline_member_id: Uuid,
        run: &crate::wire::swarm::SwarmRunWire,
    ) -> TestResult {
        let source_receipt = seeded
            .client
            .swarm_workspace_get(forge_control::SwarmWorkspaceGetRequest {
                scope: seeded.scope.clone(),
                swarm_run_id: forge_domain::SwarmRunId::from_uuid(run.swarm_run_id),
                member_id: forge_domain::SwarmMemberId::from_uuid(baseline_member_id),
            })?
            .ok_or("Forge source baseline receipt missing")?;
        assert_eq!(
            source_receipt.mode(),
            forge_domain::SwarmWorkspaceMode::Inherit
        );
        assert_eq!(run.baseline_commit_oid, source_receipt.input_commit_oid());
        assert_eq!(
            run.baseline_tree_blake3_hex,
            source_receipt.initial_tree_blake3()
        );

        Ok(())
    }

    #[tokio::test]
    async fn forge_create_handler_uses_forge_baseline_and_rejects_changed_replay_before_provision()
    -> TestResult {
        let dir = TempRuntimeDir::new("forge-create-handler")?;
        let broker = FakeSingleNodeBroker::start().await?;
        let principal =
            AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(0x9B0)));
        let runtime = Arc::new(
            OrchestrationRuntime::open_with_broker_cluster(
                &dir.0,
                dir.database_url(),
                broker.cluster_config()?,
            )?
            .with_operator_policy(OperatorPolicy::new(vec![principal])?),
        );
        let mut seeded = seed_hybrid_forge_workspace(principal, runtime.destination_id())?;
        let mut sessions = AgentSessionCatalog::open(dir.database_url())?;
        let _opened_session = sessions.open_session(&forge_domain::OpenAgentSession::new(
            forge_domain::AgentSessionId::from_uuid(seeded.session_id.into_uuid()),
            forge_domain::AgentSessionOpenRequestId::from_uuid(Uuid::now_v7()),
            principal,
            forge_domain::TimestampMillis::new(50)?,
        ))?;

        let authority =
            CoordinatorAuthority::new(seeded.client.clone(), vec![seeded.scope.clone()])?;
        let mut state =
            BackendState::new_shared(Arc::clone(&runtime), Arc::new(RealtimeHub::new()));
        state.coordinator_authority = Some(authority);
        let baseline_member_id = Uuid::now_v7();
        let request = hybrid_create_request(&seeded, baseline_member_id);
        let workspace_path = request.scope.workspace_id.to_string();
        let first = super::super::create_swarm_from_forge(
            State(state.clone()),
            Path(workspace_path.clone()),
            Extension(principal),
            Json(request.clone()),
        )
        .await
        .map_err(|error| format!("forge create handler error: {error:?}"))?;
        let SwarmReply::Success(first_status, first_response) = first else {
            return Err("expected created reply from forge create handler".into());
        };
        assert_eq!(first_status, axum::http::StatusCode::CREATED);
        assert!(!first_response.run.replayed);
        assert_eq!(
            first_response.principal,
            crate::wire::autonomy_loop::PrincipalIdentityWire::from_principal(principal)
        );

        assert_forge_baseline(&seeded, baseline_member_id, &first_response.run)?;
        let replay = super::super::create_swarm_from_forge(
            State(state.clone()),
            Path(workspace_path.clone()),
            Extension(principal),
            Json(request.clone()),
        )
        .await
        .map_err(|error| format!("forge create replay handler error: {error:?}"))?;
        let SwarmReply::Success(replay_status, replay_response) = replay else {
            return Err("expected replay reply from forge create handler".into());
        };
        assert_eq!(replay_status, axum::http::StatusCode::OK);
        assert!(replay_response.run.replayed);
        assert_eq!(
            replay_response.run.swarm_run_id,
            first_response.run.swarm_run_id
        );
        assert_eq!(
            replay_response.main_channel.channel_id,
            first_response.main_channel.channel_id
        );

        let mut conflicting_request = request;
        let conflicting_member_id = Uuid::now_v7();
        conflicting_request.baseline_member_id = conflicting_member_id.to_string();
        let conflict = super::super::create_swarm_from_forge(
            State(state.clone()),
            Path(workspace_path),
            Extension(principal),
            Json(conflicting_request),
        )
        .await;
        assert!(matches!(
            conflict,
            Err(crate::ApiError::Runtime(
                heterarchy_orchestration_runtime::RuntimeError::Conflict
            ))
        ));
        assert!(
            seeded
                .client
                .swarm_workspace_get(forge_control::SwarmWorkspaceGetRequest {
                    scope: seeded.scope.clone(),
                    swarm_run_id: forge_domain::SwarmRunId::from_uuid(
                        first_response.run.swarm_run_id
                    ),
                    member_id: forge_domain::SwarmMemberId::from_uuid(conflicting_member_id),
                })?
                .is_none()
        );

        state.stop_admission();
        state.drain().await;
        seeded.worker.shutdown()?;
        Ok(())
    }
}
