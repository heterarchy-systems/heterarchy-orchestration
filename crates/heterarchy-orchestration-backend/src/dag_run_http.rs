//! Operator-gated Axum HTTP adapters for DAG-run Graph execution.
//!
//! Exposes DAG-run creation and autonomous 3-Wave Graph launch/pause/resume,
//! full roster and two-phase watermark inspection, spawn-depth and role-gated
//! member admission, flat `(dag_run_id, seq)` structured event logs, single-flight
//! turn dispatch and quota model switching, lineage-separated adversarial verifier
//! panels and verdicts, and `converged_diff_digest` quorum convergence/settlement.

mod autonomous;
mod error_mapping;
pub(crate) mod forge_bridge;
pub(crate) mod persona_charter;
pub(crate) mod projections;
mod team_staffing;

pub(crate) use autonomous::{
    launch_autonomous_dag_run, parse_launch_mcp_servers, parse_launch_worktree,
};
pub(crate) use error_mapping::DagRunReply;

use std::time::Duration;

use axum::{
    Extension, Json, Router,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::StatusCode,
    routing::{get, post},
};
use forge_domain::{AuthenticatedPrincipal, WorkspaceId};
use heterarchy_contracts::ExecutionPlanKind;
use heterarchy_orchestration_operations::{
    AddDagRunMemberCommand, CreateDagRunCommand, CreateDagRunVerificationPanelCommand, DagRunError,
    DagRunEventAuthor, DagRunMemberIdentity, DagRunMemberState, DagRunRecord, DagRunState,
    DagRunWorkspaceMode, ForgeDagRunCreatePreflight, ForgeDagRunCreateSpec,
    KillDagRunMemberCommand, MAX_DAG_RUN_EVENTS_PAGE_SIZE, MAX_EXCLUDED_MODEL_ID_BYTES,
    MAX_EXCLUDED_MODELS, PostDagRunEventCommand, ReadDagRunEventsQuery as DomainReadEventsQuery,
    RecordDagRunVerdictCommand, SettleDagRunCommand,
};
use heterarchy_orchestration_runtime::{RuntimeError, SwitchDagRunMemberModelCommand};
use uuid::Uuid;

use crate::coordinator_authority::ForgeDagRunProvisionInput;
use crate::realtime::RealtimeEventKind;
use crate::wire::WorkspaceQueryScope;
use crate::wire::autonomy_loop::{PrincipalIdentityWire, parse_review_verdict_outcome};
use crate::wire::dag_run::{
    AbortDagRunRequest, AddDagRunMemberRequest, ConvergeDagRunRequest, ConvergeDagRunResponse,
    CreateDagRunRequest, CreateDagRunResponse, CreateDagRunVerificationPanelRequest,
    DagRunConvergenceGateWire, DagRunConvergenceTarget, DagRunErrorResponse,
    DagRunEventsPageResponse, DagRunInspectionResponse, DagRunListResponse, DagRunMemberWire,
    DagRunModelSwitchResponse, DagRunVerdictWire, DagRunVerificationPanelWire, DagRunWire,
    DispatchDagRunTurnRequest, DispatchDagRunTurnResponse, ForgeCreateDagRunRequest,
    ForgeCreateDagRunResponse, KillDagRunMemberRequest, KillDagRunMemberResponse, ListDagRunsQuery,
    MAX_DAG_RUN_HTTP_BODY_BYTES, PostDagRunEventRequest, PostDagRunEventResponse,
    ReadDagRunEventsQuery, RecordDagRunVerdictRequest, SettleDagRunRequest,
    SwitchDagRunMemberModelRequest, parse_dag_run_commit_oid, parse_dag_run_convergence_target,
    parse_dag_run_role_kind, parse_dag_run_workspace_mode, parse_non_zero_digest_hex,
    parse_optional_staffing_policy, parse_optional_worktree,
};
use crate::{ApiError, BackendState, canonical_uuid, current_timestamp_millis};
use error_mapping::{map_dag_run_dispatch_error, map_dag_run_error};
use projections::{
    ParsedConvergenceInput, enrich_dispatch_turn_response, execute_converge_dag_run,
    is_readonly_coordinator_only_baseline_run, load_full_inspection, project_member_wire,
    project_member_wires, project_model_switch_response,
};

/// Bounded wait budget for active supervised process groups to finish `SIGTERM -> SIGKILL`
/// termination and reaping before `/abort`, `/pause`, or `/kill` returns its HTTP response.
const DAG_RUN_ABORT_TERMINATION_WAIT: Duration = Duration::from_secs(5);

/// Register strict bearer-authenticated, operator-gated DAG-run HTTP endpoints.
pub(crate) fn routes() -> Router<BackendState> {
    Router::new()
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs",
            get(list_dag_runs).post(create_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/launch",
            post(autonomous::launch_autonomous_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/forge-create",
            post(create_dag_run_from_forge),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}",
            get(get_dag_run_inspection),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/pause",
            post(autonomous::pause_autonomous_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/resume",
            post(autonomous::resume_autonomous_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/abort",
            post(abort_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members",
            post(add_member),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members/{member_id}/kill",
            post(kill_member),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members/{member_id}/turns/dispatch",
            post(dispatch_member_turn),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members/{member_id}/model-switch",
            post(switch_member_model),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/events",
            get(read_events).post(post_event),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/panels",
            post(create_panel),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/verdicts",
            post(record_verdict),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/converge",
            post(converge_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/forge-converge",
            post(forge_bridge::forge_converge_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/settle",
            post(settle_dag_run),
        )
        .route(
            "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/forge-settle",
            post(forge_bridge::forge_settle_dag_run),
        )
        .route(
            "/internal/v1/workspaces/{workspace_id}/autonomy-outbox/sync",
            post(forge_bridge::sync_autonomy_outbox),
        )
        .layer(DefaultBodyLimit::max(MAX_DAG_RUN_HTTP_BODY_BYTES))
}

fn authorize_workspace_scope(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_path: &str,
) -> Result<WorkspaceId, ApiError> {
    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    Ok(WorkspaceId::from_uuid(canonical_uuid(workspace_path)?))
}

fn authorize_run_scope(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_path: &str,
    run_path: &str,
) -> Result<(WorkspaceId, Uuid), ApiError> {
    let workspace_id = authorize_workspace_scope(state, principal, workspace_path)?;
    let dag_run_id = canonical_uuid(run_path)?;
    Ok((workspace_id, dag_run_id))
}

fn authorize_member_scope(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_path: &str,
    run_path: &str,
    member_path: &str,
) -> Result<(WorkspaceId, Uuid, Uuid), ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(state, principal, workspace_path, run_path)?;
    let member_id = canonical_uuid(member_path)?;
    Ok((workspace_id, dag_run_id, member_id))
}

async fn create_dag_run(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<CreateDagRunRequest>,
) -> Result<DagRunReply<CreateDagRunResponse>, ApiError> {
    if request.excluded_models.len() > MAX_EXCLUDED_MODELS
        || request
            .excluded_models
            .iter()
            .any(|model| model.trim().is_empty() || model.len() > MAX_EXCLUDED_MODEL_ID_BYTES)
    {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    let workspace_id = authorize_workspace_scope(&state, principal, &workspace_path)?;
    let workspace_uuid = workspace_id.into_uuid();
    if let Some(scope) = &request.scope {
        crate::app_support::validate_workspace_reference(scope, None)?;
        if scope.workspace_id != workspace_uuid {
            return Err(ApiError::InvalidIdentity);
        }
        state.workspace_scope_proof(scope.clone()).await?;
    }
    let request_id = canonical_uuid(&request.request_id)?;
    let staffing_policy = parse_optional_staffing_policy(request.staffing_policy.as_deref())?;
    let baseline_commit_oid = parse_dag_run_commit_oid(&request.baseline_commit_oid)?;
    let baseline_tree_blake3 = parse_non_zero_digest_hex(&request.baseline_tree_blake3_hex)?;
    let created_at_ms = current_timestamp_millis()?;
    let command = CreateDagRunCommand {
        request_id,
        workspace_id,
        title: request.title,
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy,
        max_members: request.max_members,
        max_spawn_depth: request.max_spawn_depth,
        max_total_turns: request.max_total_turns,
        required_verifier_quorum: request.required_verifier_quorum,
        excluded_models: request.excluded_models.into_iter().collect(),
        baseline_commit_oid,
        baseline_tree_blake3,
        created_at_ms,
    };
    let publisher = state.clone();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let run = match runtime.create_dag_run(&command)? {
                Ok(run) => run,
                Err(err) => return Ok(Err(err)),
            };
            if !run.replayed() {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunChanged,
                    run.dag_run_id(),
                    run.revision(),
                    Some(workspace_uuid),
                );
            }
            Ok(Ok(run))
        })
        .await?;
    match outcome {
        Ok(run) => {
            let status = if run.replayed() {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            Ok(DagRunReply::Success(
                status,
                CreateDagRunResponse {
                    run: DagRunWire::from(&run),
                },
            ))
        }
        Err(err) => map_dag_run_error(err),
    }
}

async fn create_dag_run_from_forge(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ForgeCreateDagRunRequest>,
) -> Result<DagRunReply<ForgeCreateDagRunResponse>, ApiError> {
    let ValidatedForgeDagRunCreateRequest { scope, spec } =
        validate_forge_dag_run_create_request(&state, &workspace_path, principal, request)?;
    let workspace_id = spec.workspace_id;
    let workspace_uuid = workspace_id.into_uuid();
    let session_id = spec.session_id;
    let baseline_member_id = spec.baseline_member_id;

    require_forge_dag_run_create_access(&state, principal, session_id, scope).await?;

    let preflight = match preflight_forge_dag_run_create(&state, principal, &spec).await? {
        Ok(preflight) => preflight,
        Err(reply) => return Ok(reply),
    };

    let observed_at_ms = current_timestamp_millis()?;
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    let permit = std::sync::Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let provisioned = match authority
        .dag_run_workspace_provision(
            ForgeDagRunProvisionInput {
                workspace_id: workspace_uuid,
                session_id,
                principal,
                dag_run_id: preflight.dag_run_id(),
                member_id: baseline_member_id,
                mode: DagRunWorkspaceMode::Inherit,
                candidate_commit_oid: None,
                observed_at_ms,
            },
            permit,
        )
        .await
    {
        Ok(provisioned) => provisioned,
        Err(error) => return forge_bridge::map_coordinator_bridge_error(error),
    };

    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    let publisher = state.clone();
    let expected_run_id = preflight.dag_run_id();
    let baseline_commit_oid = provisioned.baseline_commit_oid;
    let baseline_tree_blake3 = provisioned.baseline_tree_blake3;
    let spec_for_commit = spec.clone();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let run = match runtime.create_forge_dag_run(
                &spec_for_commit,
                baseline_commit_oid,
                baseline_tree_blake3,
                observed_at_ms,
            )? {
                Ok(run) => run,
                Err(error) => return Ok(Err(error)),
            };
            if run.dag_run_id() != expected_run_id {
                return Ok(Err(DagRunError::InvalidStateTransition(
                    "Operations run identity did not match Forge provision identity",
                )));
            }
            if !run.replayed() {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunChanged,
                    run.dag_run_id(),
                    run.revision(),
                    Some(workspace_uuid),
                );
            }
            Ok(Ok(run))
        })
        .await?;

    match outcome {
        Ok(run) => Ok(forge_create_success(principal, &run)),
        Err(error) => map_dag_run_error(error),
    }
}

struct ValidatedForgeDagRunCreateRequest {
    scope: WorkspaceQueryScope,
    spec: ForgeDagRunCreateSpec,
}

fn validate_forge_dag_run_create_request(
    state: &BackendState,
    workspace_path: &str,
    principal: AuthenticatedPrincipal,
    request: ForgeCreateDagRunRequest,
) -> Result<ValidatedForgeDagRunCreateRequest, ApiError> {
    if request.excluded_models.len() > MAX_EXCLUDED_MODELS
        || request
            .excluded_models
            .iter()
            .any(|model| model.trim().is_empty() || model.len() > MAX_EXCLUDED_MODEL_ID_BYTES)
    {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }

    let workspace_id = authorize_workspace_scope(state, principal, workspace_path)?;
    let workspace_uuid = workspace_id.into_uuid();
    let request_id = canonical_uuid(&request.request_id)?;
    let session_id = canonical_uuid(&request.forge_session_id)?;
    let baseline_member_id = canonical_uuid(&request.baseline_member_id)?;
    let staffing_policy = parse_optional_staffing_policy(request.staffing_policy.as_deref())?;
    let scope = request.scope;
    crate::app_support::validate_workspace_reference(&scope, Some(session_id))?;
    if scope.workspace_id != workspace_uuid {
        return Err(ApiError::InvalidIdentity);
    }

    let spec = ForgeDagRunCreateSpec {
        request_id,
        workspace_id,
        session_id,
        baseline_member_id,
        title: request.title,
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy,
        max_members: request.max_members,
        max_spawn_depth: request.max_spawn_depth,
        max_total_turns: request.max_total_turns,
        required_verifier_quorum: request.required_verifier_quorum,
        excluded_models: request.excluded_models.into_iter().collect(),
    };

    Ok(ValidatedForgeDagRunCreateRequest { scope, spec })
}

async fn require_forge_dag_run_create_access(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    _session_id: Uuid,
    scope: WorkspaceQueryScope,
) -> Result<(), ApiError> {
    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    state.workspace_scope_proof(scope.clone()).await?;
    state
        .runtime
        .ensure_broker_owner()
        .await
        .map_err(RuntimeError::BrokerOwner)
        .map_err(ApiError::Runtime)?;
    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    state.workspace_scope_proof(scope).await?;
    Ok(())
}

async fn preflight_forge_dag_run_create(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    spec: &ForgeDagRunCreateSpec,
) -> Result<Result<ForgeDagRunCreatePreflight, DagRunReply<ForgeCreateDagRunResponse>>, ApiError> {
    let preflight = state
        .run_catalog({
            let spec = spec.clone();
            move |runtime| runtime.preflight_forge_dag_run_create(&spec)
        })
        .await?;
    let preflight = match preflight {
        Ok(preflight) => preflight,
        Err(error) => return map_dag_run_error(error).map(Err),
    };
    if let Some(run) = preflight.replay() {
        return Ok(Err(forge_create_success(principal, run)));
    }
    Ok(Ok(preflight))
}

fn forge_create_success(
    principal: AuthenticatedPrincipal,
    run: &heterarchy_orchestration_operations::DagRunRecord,
) -> DagRunReply<ForgeCreateDagRunResponse> {
    let status = if run.replayed() {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    DagRunReply::Success(
        status,
        ForgeCreateDagRunResponse {
            run: DagRunWire::from(run),
            principal: PrincipalIdentityWire::from_principal(principal),
        },
    )
}

async fn list_dag_runs(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Query(query): Query<ListDagRunsQuery>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<DagRunReply<DagRunListResponse>, ApiError> {
    let workspace_id = authorize_workspace_scope(&state, principal, &workspace_path)?;
    let limit = query.limit.unwrap_or(MAX_DAG_RUN_EVENTS_PAGE_SIZE);
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let runs = match runtime.list_dag_runs(workspace_id, limit)? {
                Ok(runs) => runs,
                Err(err) => return Ok(Err(err)),
            };
            let run_ids: Vec<Uuid> = runs.iter().map(DagRunRecord::dag_run_id).collect();
            let team_bindings = runtime.list_dag_run_team_refs(workspace_id, &run_ids)?;
            Ok(Ok((runs, team_bindings)))
        })
        .await?;
    match outcome {
        Ok((runs, team_bindings)) => Ok(DagRunReply::Success(
            StatusCode::OK,
            DagRunListResponse {
                runs: runs
                    .iter()
                    .map(|run| {
                        state.dag_run_drivers.project_run_wire_with_team(
                            run,
                            team_bindings.get(&run.dag_run_id()).copied(),
                        )
                    })
                    .collect(),
            },
        )),
        Err(err) => map_dag_run_error(err),
    }
}

async fn get_dag_run_inspection(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<DagRunReply<DagRunInspectionResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let drivers = state.dag_run_drivers.clone();
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            load_full_inspection(runtime, &drivers, workspace_id, dag_run_id)
        })
        .await?;
    match outcome {
        Ok(Some(inspection)) => Ok(DagRunReply::Success(StatusCode::OK, inspection)),
        Ok(None) => Err(ApiError::NotFound),
        Err(err) => map_dag_run_error(err),
    }
}

async fn add_member(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<AddDagRunMemberRequest>,
) -> Result<DagRunReply<DagRunMemberWire>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let member_id = canonical_uuid(&request.member_id)?;
    let role_kind = parse_dag_run_role_kind(&request.role_kind)?;
    let parent_member_id = request
        .parent_member_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    let workspace_mode = parse_dag_run_workspace_mode(&request.workspace_mode)?;
    let worktree_path = match parse_optional_worktree(request.worktree_path.as_deref())? {
        Ok(valid) => valid,
        Err(rejected) => return Ok(DagRunReply::DomainRejected(StatusCode::CONFLICT, rejected)),
    };
    let identity = DagRunMemberIdentity::from(request.identity.to_author_identity()?);
    let added_at_ms = current_timestamp_millis()?;
    let command = AddDagRunMemberCommand {
        member_id,
        workspace_id,
        dag_run_id,
        roster_name: request.roster_name,
        role_kind,
        parent_member_id,
        workspace_mode,
        worktree_path,
        identity,
        added_at_ms,
    };
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let already_existed = matches!(
                runtime.get_dag_run_snapshot(workspace_id, dag_run_id)?,
                Ok(Some(snap))
                    if snap.members().iter().any(|m| m.member_id() == command.member_id)
            );
            let added = runtime.add_dag_run_member(&command)?;
            match added {
                Ok(member) => {
                    if !already_existed {
                        publisher.publish_state_changed(
                            RealtimeEventKind::DagRunMemberStateChanged,
                            member.member_id(),
                            member.attempt_epoch().max(1),
                            Some(ws_uuid),
                        );
                    }
                    Ok(Ok(project_member_wire(runtime, &member)?))
                }
                Err(err) => Ok(Err(err)),
            }
        })
        .await?;
    match outcome {
        Ok(member) => Ok(DagRunReply::Success(StatusCode::CREATED, member)),
        Err(err) => map_dag_run_error(err),
    }
}

async fn kill_member(
    State(state): State<BackendState>,
    Path((workspace_path, run_path, member_path)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(_request): Json<KillDagRunMemberRequest>,
) -> Result<DagRunReply<KillDagRunMemberResponse>, ApiError> {
    let (workspace_id, dag_run_id, member_id) =
        authorize_member_scope(&state, principal, &workspace_path, &run_path, &member_path)?;
    let killed_at_ms = current_timestamp_millis()?;
    let command = KillDagRunMemberCommand {
        workspace_id,
        dag_run_id,
        member_id,
        killed_at_ms,
    };
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let previously_killed = match runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? {
                Ok(Some(snap)) => snap
                    .members()
                    .iter()
                    .filter(|m| m.member_state() == DagRunMemberState::Killed)
                    .map(heterarchy_orchestration_operations::DagRunMemberRecord::member_id)
                    .collect::<std::collections::BTreeSet<_>>(),
                _ => std::collections::BTreeSet::new(),
            };
            let result = runtime.kill_dag_run_member(command)?;
            match result {
                Ok(killed) => {
                    for member in &killed {
                        if !previously_killed.contains(&member.member_id()) {
                            publisher.publish_state_changed(
                                RealtimeEventKind::DagRunMemberStateChanged,
                                member.member_id(),
                                member.attempt_epoch().max(1),
                                Some(ws_uuid),
                            );
                        }
                    }
                    Ok(Ok(project_member_wires(runtime, &killed)?))
                }
                Err(err) => Ok(Err(err)),
            }
        })
        .await?;
    match outcome {
        Ok(killed_members) => {
            for member in &killed_members {
                let _ = state
                    .dag_run_dispatcher
                    .cancel_and_wait_inflight_member(
                        dag_run_id,
                        member.member_id,
                        DAG_RUN_ABORT_TERMINATION_WAIT,
                    )
                    .await;
            }
            Ok(DagRunReply::Success(
                StatusCode::OK,
                KillDagRunMemberResponse { killed_members },
            ))
        }
        Err(err) => map_dag_run_error(err),
    }
}

async fn post_event(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<PostDagRunEventRequest>,
) -> Result<DagRunReply<PostDagRunEventResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let event_id = canonical_uuid(&request.event_id)?;
    let author = match request.author_member_id.as_deref() {
        Some(member_raw) => DagRunEventAuthor::Member(canonical_uuid(member_raw)?),
        None => DagRunEventAuthor::System,
    };
    let created_at_ms = current_timestamp_millis()?;
    let body = request.body;
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let command = PostDagRunEventCommand {
                event_id,
                workspace_id,
                dag_run_id,
                author,
                body,
                created_at_ms,
            };
            let posted = runtime.post_dag_run_event(&command)?;
            if let Ok(ref outcome) = posted
                && !outcome.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunEventPosted,
                    outcome.event().event_id(),
                    outcome.event().seq().max(1),
                    Some(ws_uuid),
                );
            }
            Ok(posted)
        })
        .await?;
    match outcome {
        Ok(posted) => {
            let status = if posted.replayed() {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            Ok(DagRunReply::Success(
                status,
                PostDagRunEventResponse::from(&posted),
            ))
        }
        Err(err) => map_dag_run_error(err),
    }
}

async fn read_events(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Query(query): Query<ReadDagRunEventsQuery>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
) -> Result<DagRunReply<DagRunEventsPageResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let limit = query.limit.unwrap_or(MAX_DAG_RUN_EVENTS_PAGE_SIZE);
    let events_query = DomainReadEventsQuery {
        workspace_id,
        dag_run_id,
        after_seq: query.after_seq,
        limit,
    };
    let outcome = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.read_dag_run_events_since(events_query)
        })
        .await?;
    match outcome {
        Ok(page) => Ok(DagRunReply::Success(
            StatusCode::OK,
            DagRunEventsPageResponse::from(&page),
        )),
        Err(err) => map_dag_run_error(err),
    }
}

async fn dispatch_member_turn(
    State(state): State<BackendState>,
    Path((workspace_path, run_path, member_path)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<DispatchDagRunTurnRequest>,
) -> Result<DagRunReply<DispatchDagRunTurnResponse>, ApiError> {
    let (workspace_id, dag_run_id, member_id) =
        authorize_member_scope(&state, principal, &workspace_path, &run_path, &member_path)?;
    let fallback_now_ms = current_timestamp_millis()?;
    let dispatch_request =
        match request.to_domain(workspace_id, dag_run_id, member_id, fallback_now_ms)? {
            Ok(valid) => valid,
            Err(rejected) => {
                return Ok(DagRunReply::DomainRejected(StatusCode::CONFLICT, rejected));
            }
        };
    if let Some(raw_session_id) = forge_bridge::should_use_forge_bridge(&request) {
        return forge_bridge::dispatch_with_forge_session(
            &state,
            principal,
            dispatch_request,
            raw_session_id,
        )
        .await;
    }
    match state
        .run_dag_run_dispatch(principal, dispatch_request)
        .await?
    {
        Ok(outcome) => Ok(DagRunReply::Success(
            StatusCode::OK,
            enrich_dispatch_turn_response(&state, &outcome).await?,
        )),
        Err(err) => map_dag_run_dispatch_error(err),
    }
}

async fn switch_member_model(
    State(state): State<BackendState>,
    Path((workspace_path, run_path, member_path)): Path<(String, String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<SwitchDagRunMemberModelRequest>,
) -> Result<DagRunReply<DagRunModelSwitchResponse>, ApiError> {
    let (workspace_id, dag_run_id, member_id) =
        authorize_member_scope(&state, principal, &workspace_path, &run_path, &member_path)?;
    let target = request.to_target()?;
    let resolver = state.process_runner.current_resolver().unwrap_or_default();
    if let heterarchy_orchestration_runtime::DagRunModelSwitchTarget::UpdateProfilePreference {
        ref new_preference,
        ..
    } = target
        && !resolver.is_engine_enabled(new_preference.cli_engine())
    {
        return Ok(DagRunReply::DomainRejected(
            StatusCode::UNPROCESSABLE_ENTITY,
            DagRunErrorResponse::permanent(
                "CLI_PROVIDER_DISABLED",
                format!(
                    "CLI provider '{}' is disabled by operator configuration",
                    new_preference.cli_engine()
                ),
            ),
        ));
    }
    let updated_at_ms = current_timestamp_millis()?;
    let command = SwitchDagRunMemberModelCommand {
        workspace_id,
        dag_run_id,
        member_id,
        target,
        updated_at_ms,
    };
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            if let heterarchy_orchestration_runtime::DagRunModelSwitchTarget::RebindActiveProfile {
                new_profile_id,
            } = command.target
                && let Some(pref) = runtime
                    .resolve_execution_preferences([new_profile_id])?
                    .get(&new_profile_id)
                && !resolver.is_engine_enabled(pref.cli_engine())
            {
                return Ok(Err(DagRunError::ExcludedModelForbidden {
                    model: format!("CLI_PROVIDER_DISABLED:{}", pref.cli_engine()),
                }));
            }
            let switched = runtime.switch_dag_run_member_model_and_requeue(&command)?;
            match switched {
                Ok(res) => {
                    publisher.publish_state_changed(
                        RealtimeEventKind::DagRunMemberStateChanged,
                        res.member.member_id(),
                        res.member.attempt_epoch().max(1),
                        Some(ws_uuid),
                    );
                    Ok(Ok(project_model_switch_response(runtime, &res)?))
                }
                Err(err) => Ok(Err(err)),
            }
        })
        .await?;
    match outcome {
        Ok(switched) => Ok(DagRunReply::Success(StatusCode::OK, switched)),
        Err(DagRunError::ExcludedModelForbidden { model: ref raw })
            if raw.starts_with("CLI_PROVIDER_DISABLED:") =>
        {
            let engine = raw.trim_start_matches("CLI_PROVIDER_DISABLED:");
            Ok(DagRunReply::DomainRejected(
                StatusCode::UNPROCESSABLE_ENTITY,
                DagRunErrorResponse::permanent(
                    "CLI_PROVIDER_DISABLED",
                    format!("CLI provider '{engine}' is disabled by operator configuration"),
                ),
            ))
        }
        Err(err) => map_dag_run_error(err),
    }
}

async fn create_panel(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<CreateDagRunVerificationPanelRequest>,
) -> Result<DagRunReply<DagRunVerificationPanelWire>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let author_member_ids = request
        .author_member_ids
        .iter()
        .map(|raw| canonical_uuid(raw))
        .collect::<Result<Vec<_>, _>>()?;
    let verifier_member_ids = request
        .verifier_member_ids
        .iter()
        .map(|raw| canonical_uuid(raw))
        .collect::<Result<Vec<_>, _>>()?;
    let created_at_ms = current_timestamp_millis()?;
    let command = CreateDagRunVerificationPanelCommand {
        request_id,
        workspace_id,
        dag_run_id,
        author_member_ids,
        verifier_member_ids,
        required_quorum: request.required_quorum,
        created_at_ms,
    };
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            runtime.create_dag_run_verification_panel(&command)
        })
        .await?;
    match outcome {
        Ok(panel) => {
            let status = if panel.replayed() {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            Ok(DagRunReply::Success(
                status,
                DagRunVerificationPanelWire::from(&panel),
            ))
        }
        Err(err) => map_dag_run_error(err),
    }
}

async fn record_verdict(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<RecordDagRunVerdictRequest>,
) -> Result<DagRunReply<DagRunVerdictWire>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let panel_id = request
        .panel_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    let verifier_member_id = canonical_uuid(&request.verifier_member_id)?;
    let outcome = parse_review_verdict_outcome(&request.outcome)?;
    let reviewed_diff_digest = parse_non_zero_digest_hex(&request.reviewed_diff_digest_hex)?;
    let recorded_at_ms = current_timestamp_millis()?;
    let command = RecordDagRunVerdictCommand {
        request_id,
        workspace_id,
        dag_run_id,
        panel_id,
        verifier_member_id,
        outcome,
        reviewed_diff_digest,
        rationale: request.rationale,
        recorded_at_ms,
    };
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let result = state
        .run_operator_mutation(principal, move |runtime| {
            let recorded = runtime.record_dag_run_verdict(&command)?;
            if let Ok(ref verdict) = recorded
                && !verdict.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunVerdictRecorded,
                    verdict.verdict_id(),
                    1,
                    Some(ws_uuid),
                );
            }
            Ok(recorded)
        })
        .await?;
    match result {
        Ok(verdict) => {
            let status = if verdict.replayed() {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            Ok(DagRunReply::Success(
                status,
                DagRunVerdictWire::from(&verdict),
            ))
        }
        Err(err) => map_dag_run_error(err),
    }
}

async fn converge_dag_run(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ConvergeDagRunRequest>,
) -> Result<DagRunReply<ConvergeDagRunResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let converged_commit_oid = parse_dag_run_commit_oid(&request.converged_commit_oid)?;
    let converged_tree_blake3 = parse_non_zero_digest_hex(&request.converged_tree_blake3_hex)?;
    let converged_diff_digest = parse_non_zero_digest_hex(&request.converged_diff_digest_hex)?;
    let target = request
        .target_state
        .as_deref()
        .map(parse_dag_run_convergence_target)
        .transpose()?;
    if request.stage_candidate_only && target == Some(DagRunConvergenceTarget::Settled) {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    let observed_at_ms = current_timestamp_millis()?;
    let input = ParsedConvergenceInput {
        request_id,
        workspace_id,
        dag_run_id,
        converged_commit_oid,
        converged_tree_blake3,
        converged_diff_digest,
        target,
        stage_candidate_only: request.stage_candidate_only,
        observed_at_ms,
    };
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let converged = execute_converge_dag_run(runtime, &input)?;
            if let Ok((ref run, _, _)) = converged
                && !run.replayed()
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunChanged,
                    run.dag_run_id(),
                    run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(converged)
        })
        .await?;
    match outcome {
        Ok((run, settled, gate)) => Ok(DagRunReply::Success(
            StatusCode::OK,
            ConvergeDagRunResponse {
                run: DagRunWire::from(&run),
                settled,
                gate: gate.as_ref().map(DagRunConvergenceGateWire::from),
            },
        )),
        Err(err) => map_dag_run_error(err),
    }
}

async fn settle_dag_run(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<SettleDagRunRequest>,
) -> Result<DagRunReply<ConvergeDagRunResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let settled_at_ms = current_timestamp_millis()?;
    let command = SettleDagRunCommand {
        request_id,
        workspace_id,
        dag_run_id,
        settled_at_ms,
    };
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let settled_run = match runtime.settle_dag_run(command)? {
                Ok(run) => run,
                Err(err) => return Ok(Err(err)),
            };
            let gate = match runtime.verify_dag_run_convergence_gate(workspace_id, dag_run_id)? {
                Ok(gate) => Some(gate),
                Err(DagRunError::ReviewNotAccepted)
                    if is_readonly_coordinator_only_baseline_run(runtime, &settled_run)? =>
                {
                    None
                }
                Err(err) => return Ok(Err(err)),
            };
            if !settled_run.replayed() {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunChanged,
                    settled_run.dag_run_id(),
                    settled_run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(Ok((settled_run, gate)))
        })
        .await?;
    match outcome {
        Ok((run, gate)) => Ok(DagRunReply::Success(
            StatusCode::OK,
            ConvergeDagRunResponse {
                run: DagRunWire::from(&run),
                settled: true,
                gate: gate.as_ref().map(DagRunConvergenceGateWire::from),
            },
        )),
        Err(err) => map_dag_run_error(err),
    }
}

async fn abort_dag_run(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(_request): Json<AbortDagRunRequest>,
) -> Result<DagRunReply<DagRunWire>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let observed_at_ms = current_timestamp_millis()?;
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let was_aborted = matches!(
                runtime.get_dag_run(workspace_id, dag_run_id)?,
                Ok(Some(existing)) if existing.state() == DagRunState::Aborted
            );
            let aborted = runtime.abort_dag_run(workspace_id, dag_run_id, observed_at_ms)?;
            if let Ok(ref run) = aborted
                && !was_aborted
            {
                publisher.publish_state_changed(
                    RealtimeEventKind::DagRunChanged,
                    run.dag_run_id(),
                    run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(aborted)
        })
        .await?;
    match outcome {
        Ok(aborted) => {
            state
                .dag_run_drivers
                .cancel_and_wait_driver(
                    dag_run_id,
                    &state.dag_run_dispatcher,
                    DAG_RUN_ABORT_TERMINATION_WAIT,
                )
                .await;
            Ok(DagRunReply::Success(
                StatusCode::OK,
                DagRunWire::from(&aborted),
            ))
        }
        Err(err) => map_dag_run_error(err),
    }
}
