//! Native autonomous and manual 3-Wave Graph DAG-run HTTP launch, pause, and resume handlers.
//!
//! Bootstraps a durable [`DagRunRecord`] (`ExecutionPlanKind::Graph`), resolves or auto-creates
//! non-colliding `AgentProfile`s, seeds structured `(dag_run_id, seq)` initial events, and
//! spawns the tracked background [`DagRunAutonomousDriverRegistry`] loop.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU32, AtomicU64};

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use forge_domain::{ActivityId, AuthenticatedPrincipal, WorkspaceId};
use heterarchy_contracts::{ExecutionPlanKind, RuntimePolicy, StaffingPolicyKind};
use heterarchy_dag_engine::ConvergenceLoopSpec;
use heterarchy_execution_substrate::{
    ExecutionSubstrateMode, SubstrateResumeRoute, classify_resume_route,
};
use heterarchy_orchestration_operations::dag_run::DagRunConvergenceLoopSpec;
use heterarchy_orchestration_operations::organization::{
    OrganizationError, OrganizationId, OrganizationState,
};
use heterarchy_orchestration_operations::{
    AddDagRunMemberCommand, BindDagRunOrganizationCommand, CreateDagRunCommand,
    DagRunAcceptanceCriterion, DagRunAcceptanceCriterionSource, DagRunCommitOid, DagRunError,
    DagRunEventAuthor, DagRunEventAuthorKind, DagRunEventRecord, DagRunMemberRecord,
    DagRunMemberState, DagRunRecord, DagRunRoleKind, DagRunWorkspaceMode,
    DeclareDagRunAcceptanceCriteriaCommand, ExecutionPermissions, ForgeDagRunCreateSpec,
    ForgeWorktreeRef, MAX_DAG_RUN_EVENTS_PAGE_SIZE, MAX_DAG_RUN_ROSTER_NAME_BYTES,
    MAX_DAG_RUN_TITLE_BYTES, MAX_DAG_RUN_VERIFIER_QUORUM, MAX_EXCLUDED_MODEL_ID_BYTES,
    MAX_EXCLUDED_MODELS, PostDagRunEventCommand, ReadDagRunEventsQuery,
    validate_acceptance_criteria_list,
};
use heterarchy_orchestration_runtime::RuntimeError;
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    DagRunProfileSlotSpec, MAX_EVENT_CHUNK_BYTES, MAX_EVENT_CHUNKS, MAX_EVENT_TOTAL_BYTES,
    ResolveModelPolicyLabelsParams, TaskLaneKind, active_model_catalog,
    append_autonomous_dag_coordinator_brief, clamp_utf8_text, detect_available_cli_providers,
    disabled_cli_provider_model_ids, has_dag_harness_marker, is_excluded_benchmark_model_id_in,
    migrate_retired_benchmark_model_id_in, required_verifier_quorum_for_authors,
    resolve_active_model_policy_labels_in, resolve_or_create_dag_run_profiles,
    sanitize_excluded_model_prescriptions_in, split_event_body_into_chunks,
    unwrap_and_sanitize_dag_run_prompt_in,
};
use heterarchy_orchestration_runtime::dag_run_dispatcher::TurnContextPack;
use heterarchy_orchestration_runtime::execution_supervisor::{
    CliExecutableResolver, DagRunMcpServerSpec, MAX_DAG_RUN_MCP_SERVERS,
    parse_dag_run_mcp_server_spec_with_excluded, validate_dag_run_mcp_servers_with_excluded,
};
use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};
use uuid::Uuid;

use super::error_mapping::{DagRunReply, map_dag_run_dispatch_error, map_dag_run_error};
use super::forge_bridge::map_coordinator_bridge_error;
use super::projections::{project_member_wires, resolve_dag_run_driver_projection};
use super::team_staffing::{
    TeamBindingInput, TeamStaffingInputs, organization_not_found_rejection,
    organization_project_mismatch_rejection, resolve_organization_team_staffing,
    resolve_team_staffing,
};
use super::{
    DAG_RUN_ABORT_TERMINATION_WAIT, authorize_run_scope, authorize_workspace_scope,
    preflight_forge_dag_run_create, require_forge_dag_run_create_access,
};
use crate::coordinator_authority::ForgeDagRunProvisionInput;
use crate::dag_run_driver::anchor::{capture_worktree_anchor_async, derive_readonly_path_anchor};
use crate::dag_run_driver::context::{
    DagRunDriverContext, DriverMemberSlot, build_member_identity_with_participant,
    extract_owned_files_from_brief,
};
use crate::dag_run_driver::dag_graph::{
    BASELINE_EVENT_HEADER, run_autonomous_graph_lifecycle, run_manual_graph_lifecycle,
};
use crate::dag_run_driver::{DagRunDriverStatus, DagRunExecutionStyle};
use crate::realtime::RealtimeEventKind;
use crate::wire::WorkspaceQueryScope;
use crate::wire::dag_run::{
    DagRunDriverControlResponse, DagRunErrorResponse, LaunchAcceptanceCriterionWire,
    LaunchAutonomousDagRunRequest, LaunchAutonomousDagRunResponse, LaunchDagRunAgentSlotWire,
    LaunchDagRunMcpServerWire, PauseAutonomousDagRunRequest, ResumeAutonomousDagRunRequest,
    parse_dag_run_role_kind, parse_optional_staffing_policy, resolve_launch_permissions,
};
use crate::{ApiError, BackendState, canonical_uuid, current_timestamp_millis};

const DEFAULT_DAG_RUN_TITLE: &str = "Heterarchy DAG Run";

const AUTONOMOUS_COORDINATOR_OBJECTIVE: &str = "\
You are `@coordinator`, the Stage 1 Graph Coordinator of this Heterarchy DAG run.\n\
- Inspect the user prompt and repository context (read-only) without mutating files yourself.\n\
- If the request is purely read-only or requires zero worker file edits, answer directly and include `NO_RECRUITMENT_NEEDED` on its own line; never do so when run acceptance criteria are declared, because they must be observed by recruited Verifiers.\n\
- If an essential product or architecture ambiguity blocks safe execution, request user input using one ```dag-user-decision JSON block and stop.\n\
- Otherwise decompose the work into disjoint `worker` slices (each starting its `brief` with `OWNED_FILES:` and `OUT_OF_SCOPE:`) plus at least one independent `verifier`, ending your turn with a single ```dag-recruit JSON block.";

struct ParsedManualSlot {
    roster_name: String,
    role_kind: DagRunRoleKind,
    provider: CliEngine,
    model_id: String,
    effect: String,
    objective: String,
    persona_skill_id: Option<String>,
    allow_subagents: bool,
    write_files: Vec<String>,
    bound_profile_id: Option<AgentProfileId>,
    bound_participant_id: Option<Uuid>,
}

struct ValidatedLaunchInput {
    workspace_id: WorkspaceId,
    request_id: Uuid,
    title: String,
    prompt: String,
    substrate_mode: ExecutionSubstrateMode,
    max_members: u32,
    max_spawn_depth: u8,
    max_total_turns: u64,
    required_verifier_quorum: u32,
    coordinator_provider: CliEngine,
    coordinator_model_id: String,
    coordinator_effect: String,
    coordinator_objective_override: Option<String>,
    coordinator_persona_skill_id: Option<String>,
    manual_slots: Vec<ParsedManualSlot>,
    excluded_models: Vec<String>,
    permissions: ExecutionPermissions,
    default_worktree: ForgeWorktreeRef,
    scope: Option<WorkspaceQueryScope>,
    forge_session_id: Option<Uuid>,
    base_participant_id: Uuid,
    team_binding: Option<TeamBindingInput>,
    /// Native Organization staffing this launch, named by the request; its
    /// link must be the run Workspace.
    organization_id: Option<OrganizationId>,
    start_from_wave_index: usize,
    prior_wave_context: Option<String>,
    reused_roster_names: Vec<String>,
    acceptance_criteria: Vec<DagRunAcceptanceCriterion>,
    capture_baseline: Option<bool>,
    task_lane: Option<TaskLaneKind>,
    convergence_loop: Option<ConvergenceLoopSpec>,
    turn_context_pack: Option<TurnContextPack>,
    mcp_servers: Vec<DagRunMcpServerSpec>,
}

#[allow(clippy::too_many_lines)]
pub(crate) async fn launch_autonomous_dag_run(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<LaunchAutonomousDagRunRequest>,
) -> Result<DagRunReply<LaunchAutonomousDagRunResponse>, ApiError> {
    let workspace_id = authorize_workspace_scope(&state, principal, &workspace_path)?;
    let request_id = canonical_uuid(&request.request_id)?;
    let requested_organization = request
        .organization_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;

    if let Some(replayed_run_id) = state
        .dag_run_drivers
        .lookup_launch_replay(workspace_id.into_uuid(), request_id)
        && let Ok(requested_criteria) =
            parse_launch_acceptance_criteria(&request.acceptance_criteria)
        && let Some(replayed_reply) = try_build_launch_replay_response(
            &state,
            principal,
            workspace_id,
            replayed_run_id,
            requested_organization,
            &requested_criteria,
        )
        .await?
    {
        return Ok(replayed_reply);
    }

    let validated = match validate_launch_request(&state, workspace_id, request_id, request).await?
    {
        Ok(valid) => valid,
        Err(rejected) => return Ok(rejected),
    };

    let baseline_member_id = Uuid::now_v7();
    let run = match create_or_replay_launch_run(&state, principal, &validated, baseline_member_id)
        .await?
    {
        Ok(run) => run,
        Err(rejected) => return Ok(rejected),
    };

    if run.replayed()
        && let Some(replayed_reply) = try_build_launch_replay_response(
            &state,
            principal,
            workspace_id,
            run.dag_run_id(),
            validated.organization_id.map(OrganizationId::into_uuid),
            &validated.acceptance_criteria,
        )
        .await?
    {
        // Only a successful replay may short-circuit later retries; a rejected
        // one (an unbound Organization-staffed run) must be re-checked durably.
        if matches!(replayed_reply, DagRunReply::Success(..)) {
            state.dag_run_drivers.record_launch_replay(
                workspace_id.into_uuid(),
                request_id,
                run.dag_run_id(),
            );
        }
        return Ok(replayed_reply);
    }

    if let Err(rejected) = bind_launch_team(&state, principal, &validated, &run).await? {
        return Ok(rejected);
    }

    if let Err(err) =
        declare_request_acceptance_criteria(&state, principal, &validated, run.dag_run_id()).await?
    {
        return map_dag_run_error(err);
    }

    if let Some(spec) = validated.convergence_loop {
        let op_spec = DagRunConvergenceLoopSpec {
            max_rounds: spec.max_rounds,
            require_reviewer_gate: spec.require_reviewer_gate,
        };
        let recorded_at_ms = current_timestamp_millis()?;
        let dispatcher = state.dag_run_dispatcher.clone();
        let dag_run_id = run.dag_run_id();
        let persisted = state
            .run_catalog(move |runtime| {
                runtime.require_operator(principal)?;
                Ok(dispatcher.record_convergence_spec(
                    workspace_id,
                    dag_run_id,
                    op_spec,
                    recorded_at_ms,
                ))
            })
            .await?;
        if let Err(err) = persisted {
            return map_dag_run_dispatch_error(err);
        }
    }

    let (driver_members, member_wires) = match bootstrap_launch_roster_and_events(
        &state,
        principal,
        &validated,
        &run,
        baseline_member_id,
    )
    .await?
    {
        Ok(bootstrapped) => bootstrapped,
        Err(rejected) => return Ok(rejected),
    };

    if let Some(pack) = validated.turn_context_pack.clone()
        && let Err(err) = state
            .dag_run_dispatcher
            .register_turn_context_pack(run.dag_run_id(), pack)
    {
        return Ok(DagRunReply::DomainRejected(
            StatusCode::UNPROCESSABLE_ENTITY,
            DagRunErrorResponse::permanent("INVALID_TURN_CONTEXT_PACK", err.to_string()),
        ));
    }

    if let Err(err) =
        spawn_launched_graph_driver(&state, principal, &validated, &run, driver_members)
    {
        state
            .dag_run_dispatcher
            .clear_turn_context_pack(run.dag_run_id());
        return Err(err);
    }
    state.dag_run_drivers.record_launch_replay(
        workspace_id.into_uuid(),
        request_id,
        run.dag_run_id(),
    );

    let (driver_status, _) = state
        .dag_run_drivers
        .status_and_disposition(run.dag_run_id(), run.state());
    let bound_team = validated
        .team_binding
        .as_ref()
        .map(TeamBindingInput::team_ref);
    Ok(DagRunReply::Success(
        StatusCode::CREATED,
        LaunchAutonomousDagRunResponse {
            run: state
                .dag_run_drivers
                .project_run_wire_with_team(&run, bound_team),
            members: member_wires,
            driver_status: driver_status.as_str().to_owned(),
            replayed: false,
        },
    ))
}

pub(super) async fn pause_autonomous_dag_run(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<PauseAutonomousDagRunRequest>,
) -> Result<DagRunReply<DagRunDriverControlResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    if let Some(raw_req_id) = request.request_id.as_deref() {
        let _ = canonical_uuid(raw_req_id)?;
    }

    let existing = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.get_dag_run(workspace_id, dag_run_id)
        })
        .await?;
    let run = match existing {
        Ok(Some(run)) => run,
        Ok(None) => return Err(ApiError::NotFound),
        Err(err) => return map_dag_run_error(err),
    };
    if run.state().is_terminal() {
        return Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_STATE_TRANSITION",
                format!(
                    "cannot pause terminal DAG run in state {}",
                    run.state().as_str()
                ),
            ),
        ));
    }

    state
        .dag_run_drivers
        .pause_driver(
            dag_run_id,
            &state.dag_run_dispatcher,
            DAG_RUN_ABORT_TERMINATION_WAIT,
        )
        .await;

    load_driver_control_response(&state, principal, workspace_id, dag_run_id).await
}

#[allow(clippy::too_many_lines)]
pub(super) async fn resume_autonomous_dag_run(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ResumeAutonomousDagRunRequest>,
) -> Result<DagRunReply<DagRunDriverControlResponse>, ApiError> {
    let (workspace_id, dag_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let _request_id = canonical_uuid(&request.request_id)?;
    if request.excluded_models.len() > MAX_EXCLUDED_MODELS
        || request
            .excluded_models
            .iter()
            .any(|model| model.trim().is_empty() || model.len() > MAX_EXCLUDED_MODEL_ID_BYTES)
    {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    let permissions = resolve_launch_permissions(
        request.approval_mode.as_deref(),
        request.permissions.as_ref(),
    )?;
    let default_worktree = match parse_launch_worktree(&request.default_worktree_path)? {
        Ok(valid) => valid,
        Err(rejected) => return Ok(DagRunReply::DomainRejected(StatusCode::CONFLICT, rejected)),
    };
    if permissions.allow_workspace_write() && !default_worktree.as_path().is_dir() {
        return Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_WORKTREE_PATH",
                "DAG-run worktree directory does not exist on disk",
            ),
        ));
    }
    let forge_session_id = request
        .forge_session_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;

    let hydrated = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snapshot = match runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => return Ok(Ok(None)),
                Err(err) => return Ok(Err(err)),
            };
            let events = match runtime.read_dag_run_events_since(ReadDagRunEventsQuery {
                workspace_id,
                dag_run_id,
                after_seq: None,
                limit: MAX_DAG_RUN_EVENTS_PAGE_SIZE,
            })? {
                Ok(page) => page,
                Err(err) => return Ok(Err(err)),
            };
            let preferences = runtime.resolve_execution_preferences(
                snapshot.members().iter().map(|m| m.identity().profile_id()),
            )?;
            Ok(Ok(Some((snapshot, events.events().to_vec(), preferences))))
        })
        .await?;

    let (snapshot, events, preferences) = match hydrated {
        Ok(Some(bundle)) => bundle,
        Ok(None) => return Err(ApiError::NotFound),
        Err(err) => return map_dag_run_error(err),
    };
    let run = snapshot.run();
    if run.state().is_terminal() {
        return Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_STATE_TRANSITION",
                format!(
                    "cannot resume terminal DAG run in state {}",
                    run.state().as_str()
                ),
            ),
        ));
    }
    if snapshot
        .members()
        .iter()
        .filter(|m| m.member_state() != DagRunMemberState::Killed)
        .any(|m| !preferences.contains_key(&m.identity().profile_id()))
    {
        return Ok(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "MISSING_EXECUTION_PREFERENCE",
                "active DAG-run member profile is missing a bound ExecutionPreference",
            ),
        ));
    }

    let resolver = state.process_runner.current_resolver().unwrap_or_default();
    if let Some(disabled_engine) = snapshot
        .members()
        .iter()
        .filter(|m| m.member_state() != DagRunMemberState::Killed)
        .filter_map(|m| preferences.get(&m.identity().profile_id()))
        .map(heterarchy_orchestration_sessions::ExecutionPreference::cli_engine)
        .find(|engine| !resolver.is_engine_enabled(*engine))
    {
        return Ok(cli_provider_disabled_reply(disabled_engine));
    }

    let catalog = load_effective_model_catalog(&state).await;
    let mut resume_excluded_set: BTreeSet<String> = request.excluded_models.into_iter().collect();
    resume_excluded_set.extend(disabled_cli_provider_model_ids(&catalog, &resolver));
    let resume_excluded: Vec<String> = resume_excluded_set.into_iter().collect();

    let (current_status, _) = state
        .dag_run_drivers
        .status_and_disposition(dag_run_id, run.state());
    if current_status != DagRunDriverStatus::Running {
        spawn_resumed_graph_driver(
            &state,
            principal,
            &snapshot,
            &events,
            &preferences,
            permissions,
            default_worktree,
            resume_excluded,
            forge_session_id,
        )
        .await?;
    }

    load_driver_control_response(&state, principal, workspace_id, dag_run_id).await
}

async fn load_driver_control_response(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<DagRunReply<DagRunDriverControlResponse>, ApiError> {
    let drivers = state.dag_run_drivers.clone();
    let loaded = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snapshot = match runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => return Ok(Ok(None)),
                Err(err) => return Ok(Err(err)),
            };
            let projection = match resolve_dag_run_driver_projection(runtime, &drivers, &snapshot)?
            {
                Ok(proj) => proj,
                Err(err) => return Ok(Err(err)),
            };
            let members = project_member_wires(runtime, snapshot.members())?;
            let team_id = runtime.get_dag_run_team_ref(workspace_id, dag_run_id)?;
            let run_wire = drivers.project_run_wire_with_team(snapshot.run(), team_id);
            Ok(Ok(Some(DagRunDriverControlResponse {
                run: run_wire,
                members,
                driver_status: projection.driver_status.as_str().to_owned(),
                terminal_disposition: projection
                    .terminal_disposition
                    .map(|disp| disp.as_str().to_owned()),
                terminal_summary: projection.terminal_summary,
            })))
        })
        .await?;
    match loaded {
        Ok(Some(response)) => Ok(DagRunReply::Success(StatusCode::OK, response)),
        Ok(None) => Err(ApiError::NotFound),
        Err(err) => map_dag_run_error(err),
    }
}

/// A replay that names an Organization must find the run's Organization
/// staffing binding; otherwise the earlier launch did not finish binding and
/// the replay fails closed instead of reporting success. The replay's request
/// acceptance criteria are reconciled with the run's stored set before success
/// is reported (see `reconcile_replayed_acceptance_criteria`); the in-memory
/// replay shortcut is skipped for invalid criteria, which validation then rejects.
async fn try_build_launch_replay_response(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    expected_organization: Option<Uuid>,
    requested_criteria: &[DagRunAcceptanceCriterion],
) -> Result<Option<DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    let drivers = state.dag_run_drivers.clone();
    let loaded = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snapshot = match runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => return Ok(Ok(None)),
                Err(err) => return Ok(Err(err)),
            };
            let members = project_member_wires(runtime, snapshot.members())?;
            let (driver_status, _) =
                drivers.status_and_disposition(dag_run_id, snapshot.run().state());
            let team_id = runtime.get_dag_run_team_ref(workspace_id, dag_run_id)?;
            if let Some(expected) = expected_organization
                && team_id.and_then(|team| team.organization_id) != Some(expected)
            {
                return Ok(Ok(Some(Err(()))));
            }
            let mut run_wire = drivers.project_run_wire_with_team(snapshot.run(), team_id);
            run_wire.replayed = true;
            Ok(Ok(Some(Ok(LaunchAutonomousDagRunResponse {
                run: run_wire,
                members,
                driver_status: driver_status.as_str().to_owned(),
                replayed: true,
            }))))
        })
        .await?;
    match loaded {
        Ok(Some(Ok(resp))) => {
            if let Err(rejected) = reconcile_replayed_acceptance_criteria(
                state,
                principal,
                workspace_id,
                dag_run_id,
                requested_criteria,
            )
            .await?
            {
                return Ok(Some(rejected));
            }
            Ok(Some(DagRunReply::Success(StatusCode::OK, resp)))
        }
        Ok(Some(Err(()))) => Ok(Some(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "ORG_STAFFING_BIND_INCOMPLETE",
                "the launch named an Organization but the run has no Organization staffing binding",
            ),
        ))),
        Ok(None) => Ok(None),
        Err(err) => map_dag_run_error(err).map(Some),
    }
}

/// A launch replay must carry the request acceptance criteria of the run it replays. The
/// idempotent declare stores them when the original launch stopped between creating the run and
/// declaring its criteria; any other difference, including a replay without criteria for a run
/// that has request criteria, is the same conflict as a replay with a different payload.
async fn reconcile_replayed_acceptance_criteria(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    requested: &[DagRunAcceptanceCriterion],
) -> Result<Result<(), DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    let stored = if requested.is_empty() {
        state
            .run_catalog(move |runtime| {
                runtime.require_operator(principal)?;
                runtime.list_dag_run_acceptance_criteria(workspace_id, dag_run_id)
            })
            .await?
    } else {
        let command = DeclareDagRunAcceptanceCriteriaCommand {
            workspace_id,
            dag_run_id,
            source: DagRunAcceptanceCriterionSource::Request,
            criteria: requested.to_vec(),
            declared_at_ms: current_timestamp_millis()?,
        };
        state
            .run_operator_mutation(principal, move |runtime| {
                runtime.declare_dag_run_acceptance_criteria(&command)
            })
            .await?
            .map(|declaration| declaration.criteria().to_vec())
    };
    let stored = match stored {
        Ok(stored) => stored,
        Err(err) => return map_dag_run_error(err).map(Err),
    };
    let stored_request: BTreeMap<&str, &str> = stored
        .iter()
        .filter(|record| record.source() == DagRunAcceptanceCriterionSource::Request)
        .map(|record| (record.criterion_id(), record.text()))
        .collect();
    let requested_set: BTreeMap<&str, &str> = requested
        .iter()
        .map(|criterion| (criterion.id(), criterion.text()))
        .collect();
    let matches = stored_request == requested_set
        && (requested.is_empty() || stored_request.len() == stored.len());
    if matches {
        Ok(Ok(()))
    } else {
        Err(ApiError::Runtime(RuntimeError::Conflict))
    }
}

fn launch_rejection<T>(
    status: StatusCode,
    code: &'static str,
    message: &'static str,
) -> DagRunReply<T> {
    DagRunReply::DomainRejected(status, DagRunErrorResponse::permanent(code, message))
}

/// Select the native Organization staffing a launch. `organizationId`
/// requires `teamId`. The Organization must hold governance authority
/// (ACTIVE and linked, else 404 `ORGANIZATION_NOT_FOUND`) and be linked to
/// the run Workspace (else 409 `ORGANIZATION_PROJECT_MISMATCH`); both are
/// decided before any run exists, so a refused launch leaves no run behind.
async fn resolve_launch_organization(
    state: &BackendState,
    workspace_id: WorkspaceId,
    team_id: Option<Uuid>,
    raw_organization: Option<&str>,
    forge_session_id: Option<Uuid>,
) -> Result<Result<Option<OrganizationId>, DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    let requested = raw_organization.map(canonical_uuid).transpose()?;
    if requested.is_some() && team_id.is_none() {
        return Ok(Err(launch_rejection(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
            "organizationId requires teamId",
        )));
    }
    let Some(organization) = requested else {
        return Ok(Ok(None));
    };
    if forge_session_id.is_some() {
        return Ok(Err(launch_rejection(
            StatusCode::UNPROCESSABLE_ENTITY,
            "ORG_STAFFED_FORGE_SESSION_UNSUPPORTED",
            "Organization-staffed DAG runs do not support forgeSessionId",
        )));
    }
    let organization =
        OrganizationId::from_uuid(organization).map_err(|_| ApiError::InvalidIdentity)?;
    let read = state
        .run_catalog(move |runtime| {
            Ok(runtime.organization_ledger(organization)?.map(|ledger| {
                (
                    ledger.organization.state(),
                    ledger.organization.workspace_id(),
                )
            }))
        })
        .await?;
    let linked = match read {
        Ok((OrganizationState::Active, Some(linked))) => linked,
        Ok(_) | Err(OrganizationError::OrganizationNotFound) => {
            return Ok(Err(organization_not_found_rejection()));
        }
        Err(domain) => {
            let (status, code, message) = crate::organization::error_parts(&domain);
            return Ok(Err(DagRunReply::DomainRejected(
                status,
                DagRunErrorResponse::permanent(code, message),
            )));
        }
    };
    if linked != workspace_id {
        return Ok(Err(organization_project_mismatch_rejection()));
    }
    Ok(Ok(Some(organization)))
}

/// Durably record the launch's Team binding on the created run. A failed
/// Organization bind aborts the fresh run before the error is returned.
async fn bind_launch_team(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    validated: &ValidatedLaunchInput,
    run: &DagRunRecord,
) -> Result<Result<(), DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    let workspace_id = validated.workspace_id;
    let dag_run_id = run.dag_run_id();
    let bound_at_ms = current_timestamp_millis()?;
    match validated.team_binding.as_ref() {
        None => Ok(Ok(())),
        Some(TeamBindingInput::Legacy(binding)) => {
            let bind_cmd = BindDagRunOrganizationCommand {
                dag_run_id,
                workspace_id,
                team_id: binding.team_id,
                leader_participant_id: binding.leader_participant_id,
                leadership_revision: binding.leadership_revision,
                bound_at_ms,
            };
            let _ = state
                .run_operator_mutation(principal, move |runtime| {
                    runtime.bind_dag_run_organization(&bind_cmd)
                })
                .await?;
            Ok(Ok(()))
        }
        Some(TeamBindingInput::Organization { staffing, .. }) => {
            let bind_cmd = staffing.bind_command(dag_run_id, workspace_id, bound_at_ms);
            let bound = state
                .run_operator_mutation(principal, move |runtime| {
                    runtime.bind_dag_run_organization_staffing(&bind_cmd)
                })
                .await;
            let rejection = match bound {
                Ok(Ok(_)) => return Ok(Ok(())),
                Ok(Err(domain)) => {
                    let (status, code, message) = crate::organization::error_parts(&domain);
                    Ok(Err(DagRunReply::DomainRejected(
                        status,
                        DagRunErrorResponse::permanent(code, message),
                    )))
                }
                Err(error) => Err(error),
            };
            // A fresh run whose bind failed is aborted. If the abort itself
            // fails, that error is surfaced: the run stays ACTIVE and unbound,
            // and its replay never answers success without a binding.
            if !run.replayed() {
                let aborted = state
                    .run_operator_mutation(principal, move |runtime| {
                        runtime.abort_dag_run(workspace_id, dag_run_id, bound_at_ms)
                    })
                    .await?;
                if let Err(err) = aborted {
                    return map_dag_run_error(err).map(Err);
                }
            }
            rejection
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn validate_launch_request(
    state: &BackendState,
    workspace_id: WorkspaceId,
    request_id: Uuid,
    request: LaunchAutonomousDagRunRequest,
) -> Result<Result<ValidatedLaunchInput, DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    if request.prompt.trim().is_empty() || request.prompt.len() > MAX_EVENT_TOTAL_BYTES {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    let acceptance_criteria = match parse_launch_acceptance_criteria(&request.acceptance_criteria) {
        Ok(criteria) => criteria,
        Err(reason) => {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::UNPROCESSABLE_ENTITY,
                DagRunErrorResponse::permanent("INVALID_ACCEPTANCE_CRITERIA", reason),
            )));
        }
    };
    if request.excluded_models.len() > MAX_EXCLUDED_MODELS
        || request
            .excluded_models
            .iter()
            .any(|model| model.trim().is_empty() || model.len() > MAX_EXCLUDED_MODEL_ID_BYTES)
    {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    if let Some(raw_plan) = request.execution_plan.as_deref()
        && ExecutionPlanKind::from_str(raw_plan).is_err()
    {
        return Ok(Err(DagRunReply::DomainRejected(
            StatusCode::UNPROCESSABLE_ENTITY,
            DagRunErrorResponse::permanent(
                "INVALID_EXECUTION_PLAN",
                format!("unsupported executionPlan '{raw_plan}' (only GRAPH is supported)"),
            ),
        )));
    }
    let style = DagRunExecutionStyle::parse_optional(request.execution_style.as_deref())?;
    let explicit_staffing = match request.staffing_policy.as_deref() {
        None => None,
        Some(raw) => match parse_optional_staffing_policy(Some(raw)) {
            Ok(policy) => Some(policy),
            Err(_) => {
                return Ok(Err(DagRunReply::DomainRejected(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    DagRunErrorResponse::permanent(
                        "INVALID_STAFFING_POLICY",
                        format!("unsupported staffingPolicy '{raw}' (expected AUTO or MANUAL)"),
                    ),
                )));
            }
        },
    };
    let task_lane = match request
        .task_lane
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => None,
        Some(raw) => match TaskLaneKind::parse(raw) {
            Some(lane) => Some(lane),
            None => {
                return Ok(Err(DagRunReply::DomainRejected(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    DagRunErrorResponse::permanent(
                        "INVALID_TASK_LANE",
                        format!(
                            "unsupported taskLane '{raw}' (expected deep_architecture, visual_ui, quick_fix, security_audit, or research_synthesis)"
                        ),
                    ),
                )));
            }
        },
    };
    let convergence_loop = match request.convergence_loop {
        None => None,
        Some(spec) => {
            match ConvergenceLoopSpec::try_new(spec.max_rounds, spec.require_reviewer_gate) {
                Ok(valid) => Some(valid),
                Err(err) => {
                    return Ok(Err(DagRunReply::DomainRejected(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        DagRunErrorResponse::permanent("INVALID_CONVERGENCE_LOOP", err.to_string()),
                    )));
                }
            }
        }
    };
    let turn_context_pack = match request.turn_context_pack {
        None => None,
        Some(pack) => match pack.validate() {
            Ok(()) => Some(pack),
            Err(err) => {
                return Ok(Err(DagRunReply::DomainRejected(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    DagRunErrorResponse::permanent("INVALID_TURN_CONTEXT_PACK", err.to_string()),
                )));
            }
        },
    };
    let resolver = state.process_runner.current_resolver().unwrap_or_default();
    let mcp_servers =
        match parse_launch_mcp_servers(&request.mcp_servers, resolver.excluded_build_root()) {
            Ok(servers) => servers,
            Err(reason) => {
                return Ok(Err(DagRunReply::DomainRejected(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    DagRunErrorResponse::permanent("INVALID_MCP_SERVERS", reason),
                )));
            }
        };
    if style == DagRunExecutionStyle::ManualRoster && request.agent_slots.is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    if explicit_staffing == Some(StaffingPolicyKind::Auto) && !request.agent_slots.is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    if explicit_staffing == Some(StaffingPolicyKind::Manual) && request.agent_slots.is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }

    let permissions = resolve_launch_permissions(
        request.approval_mode.as_deref(),
        request.permissions.as_ref(),
    )?;
    let default_worktree = match parse_launch_worktree(&request.default_worktree_path)? {
        Ok(valid) => valid,
        Err(rejected) => {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                rejected,
            )));
        }
    };
    if permissions.allow_workspace_write() && !default_worktree.as_path().is_dir() {
        return Ok(Err(DagRunReply::DomainRejected(
            StatusCode::CONFLICT,
            DagRunErrorResponse::permanent(
                "INVALID_WORKTREE_PATH",
                "DAG-run worktree directory does not exist on disk",
            ),
        )));
    }

    let forge_session_id = request
        .forge_session_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    if let Some(scope) = &request.scope {
        crate::app_support::validate_workspace_reference(scope, forge_session_id)?;
        if scope.workspace_id != workspace_id.into_uuid() {
            return Err(ApiError::InvalidIdentity);
        }
        if forge_session_id.is_none() {
            state.workspace_scope_proof(scope.clone()).await?;
        }
    } else if forge_session_id.is_some() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }

    let mut base_participant_id = match request.participant_id.as_deref() {
        Some(raw) => canonical_uuid(raw)?,
        None => Uuid::now_v7(),
    };
    let requested_team_id = request.team_id.as_deref().map(canonical_uuid).transpose()?;
    let organization_id = match resolve_launch_organization(
        state,
        workspace_id,
        requested_team_id,
        request.organization_id.as_deref(),
        forge_session_id,
    )
    .await?
    {
        Ok(organization) => organization,
        Err(rejected) => return Ok(Err(rejected)),
    };
    // The roster of an Organization-staffed run is its Team. The request names
    // no slots, and whatever staffingPolicy it carries the Team policy applies:
    // every joined member is seeded and the run is persisted MANUAL, so the
    // Coordinator never recruits (fresh or on resume).
    if organization_id.is_some() && !request.agent_slots.is_empty() {
        return Ok(Err(launch_rejection(
            StatusCode::UNPROCESSABLE_ENTITY,
            "INVALID_INPUT",
            "Organization-staffed DAG runs are staffed by the Team and accept no agentSlots",
        )));
    }
    let explicit_staffing = if organization_id.is_some() {
        Some(StaffingPolicyKind::Manual)
    } else {
        explicit_staffing
    };

    let catalog = load_effective_model_catalog(state).await;
    let disabled_models = disabled_cli_provider_model_ids(&catalog, &resolver);

    let ws_excluded = state
        .run_catalog(move |runtime| runtime.get_workspace_excluded_models(workspace_id))
        .await
        .unwrap_or_default();
    // The staffing Organization's policy binds wherever its Team runs; it is
    // read fail-closed and persisted on the run.
    let org_excluded = match organization_id {
        Some(organization) => {
            state
                .run_catalog(move |runtime| {
                    runtime.get_workspace_excluded_models(organization.scope())
                })
                .await?
        }
        None => BTreeSet::new(),
    };
    let mut combined_excluded_set: BTreeSet<String> =
        request.excluded_models.iter().cloned().collect();
    combined_excluded_set.extend(ws_excluded);
    combined_excluded_set.extend(org_excluded.iter().cloned());
    combined_excluded_set.extend(disabled_models.iter().cloned());
    let combined_excluded: Vec<String> = combined_excluded_set.into_iter().collect();

    let mut run_excluded_set: BTreeSet<String> = request.excluded_models.iter().cloned().collect();
    run_excluded_set.extend(org_excluded);
    run_excluded_set.extend(disabled_models);
    let effective_request_excluded: Vec<String> = run_excluded_set
        .into_iter()
        .take(MAX_EXCLUDED_MODELS)
        .collect();

    let mut coordinator_provider = parse_cli_engine(&request.coordinator_provider)?;
    if !resolver.is_engine_enabled(coordinator_provider) {
        return Ok(Err(cli_provider_disabled_reply(coordinator_provider)));
    }
    let mut coordinator_model_id = migrate_retired_benchmark_model_id_in(
        &catalog,
        request.coordinator_model_id.trim(),
        Some(coordinator_provider),
    );
    if coordinator_model_id.is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    if is_excluded_benchmark_model_id_in(&catalog, &coordinator_model_id, &combined_excluded) {
        return Ok(Err(DagRunReply::DomainRejected(
            StatusCode::UNPROCESSABLE_ENTITY,
            DagRunErrorResponse::permanent(
                "EXCLUDED_MODEL_FORBIDDEN",
                format!("coordinator model '{coordinator_model_id}' is excluded by policy"),
            ),
        )));
    }
    let mut coordinator_effect = normalize_effect(&request.coordinator_effect)?;

    let (coord_override, mut manual_slots) = match parse_manual_agent_slots(
        &catalog,
        &resolver,
        &request.agent_slots,
        &combined_excluded,
    )? {
        Ok(parsed) => parsed,
        Err(rejected) => return Ok(Err(rejected)),
    };
    let has_coord_override = coord_override.is_some();
    let mut coordinator_objective_override = None;
    let mut coordinator_persona_skill_id = None;
    if let Some(coord_slot) = coord_override {
        coordinator_provider = coord_slot.provider;
        coordinator_model_id = coord_slot.model_id;
        coordinator_effect = coord_slot.effect;
        let objective = match coord_slot.persona_skill_id.as_deref() {
            Some(skill_id) => {
                super::persona_charter::append_persona_charter_by_id(coord_slot.objective, skill_id)
            }
            None => coord_slot.objective,
        };
        coordinator_persona_skill_id = coord_slot.persona_skill_id;
        coordinator_objective_override = Some(objective);
    }

    let available_providers = detect_available_cli_providers(&resolver);
    let mut team_binding: Option<TeamBindingInput> = None;
    let mut sole_leader_team_note: Option<String> = None;
    if let Some(team_id) = requested_team_id {
        let inputs = TeamStaffingInputs {
            workspace_id,
            team_id,
            explicit_staffing,
            has_manual_agent_slots: !request.agent_slots.is_empty(),
            catalog: &catalog,
            resolver: &resolver,
            combined_excluded: &combined_excluded,
            available_providers: &available_providers,
        };
        let staffing_outcome = match organization_id {
            Some(organization) => {
                resolve_organization_team_staffing(state, &inputs, organization, request_id).await?
            }
            None => resolve_team_staffing(state, &inputs).await?,
        };
        let staffing = match staffing_outcome {
            Ok(staffing_plan) => staffing_plan,
            Err(rejected) => return Ok(Err(rejected)),
        };
        base_participant_id = staffing.binding.coordinator_participant_id();
        team_binding = Some(staffing.binding);
        sole_leader_team_note = staffing.sole_leader_team_note;
        if !has_coord_override {
            coordinator_provider = staffing.coordinator_provider;
            coordinator_model_id = staffing.coordinator_model_id;
            coordinator_effect = staffing.coordinator_effect;
            if coordinator_objective_override.is_none() {
                coordinator_objective_override = staffing.coordinator_objective_override;
            }
        }
        if manual_slots.is_empty() && !staffing.seeded_slots.is_empty() {
            manual_slots = staffing
                .seeded_slots
                .into_iter()
                .map(|slot| ParsedManualSlot {
                    roster_name: slot.roster_name,
                    role_kind: slot.role_kind,
                    provider: slot.provider,
                    model_id: slot.model_id,
                    effect: slot.effect,
                    objective: slot.objective,
                    persona_skill_id: None,
                    allow_subagents: false,
                    write_files: Vec::new(),
                    bound_profile_id: slot.bound_profile_id,
                    bound_participant_id: slot.bound_participant_id,
                })
                .collect();
        }
    }
    let explicit_worker_model = manual_slots
        .iter()
        .find(|s| matches!(s.role_kind, DagRunRoleKind::Worker | DagRunRoleKind::Helper))
        .map(|s| s.model_id.as_str());
    let explicit_verifier_model = manual_slots
        .iter()
        .find(|s| s.role_kind == DagRunRoleKind::Verifier)
        .map(|s| s.model_id.as_str());
    let policy_labels = resolve_active_model_policy_labels_in(
        &catalog,
        &ResolveModelPolicyLabelsParams {
            coordinator_provider,
            coordinator_model_id: &coordinator_model_id,
            coordinator_effect: &coordinator_effect,
            explicit_worker_model_id: explicit_worker_model,
            explicit_verifier_model_id: explicit_verifier_model,
            excluded_models: &combined_excluded,
            available_providers: &available_providers,
        },
    );
    let sanitized = unwrap_and_sanitize_dag_run_prompt_in(
        &catalog,
        &request.prompt,
        &combined_excluded,
        &policy_labels,
    );
    if sanitized.prompt.trim().is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }

    let is_autonomous_dag = manual_slots.is_empty()
        && explicit_staffing != Some(StaffingPolicyKind::Manual)
        && (matches!(
            style,
            DagRunExecutionStyle::Autonomous | DagRunExecutionStyle::StagedDagWaves
        ) || has_dag_harness_marker(&sanitized.prompt));
    let substrate_mode = match explicit_staffing {
        Some(staffing) => ExecutionSubstrateMode::new(ExecutionPlanKind::Graph, staffing),
        None if !manual_slots.is_empty() => {
            ExecutionSubstrateMode::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Manual)
        }
        None => ExecutionSubstrateMode::classify_launch(style, is_autonomous_dag),
    };
    let roster_budget = match substrate_mode.validate_roster_budget(request.count) {
        Ok(budget) => budget,
        Err(err) => {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::UNPROCESSABLE_ENTITY,
                DagRunErrorResponse::permanent("ROSTER_COUNT_OUT_OF_BOUNDS", err.to_string()),
            )));
        }
    };
    let total_manual_roster = u32::try_from(manual_slots.len().saturating_add(1))
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    let max_members = if organization_id.is_some() {
        // No member can join an Organization-staffed run beyond its Team.
        total_manual_roster
    } else if manual_slots.is_empty() {
        roster_budget.max_members()
    } else {
        roster_budget.max_members().max(total_manual_roster)
    };
    if max_members > RuntimePolicy::default().max_launch_agents {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }

    let policy = RuntimePolicy::default();
    let max_spawn_depth = substrate_mode.autonomous_max_spawn_depth(&policy);
    let max_total_turns = u64::from(max_members).saturating_mul(16).max(32);

    let required_verifier_quorum = if manual_slots.is_empty() {
        1
    } else {
        let author_count = manual_slots
            .iter()
            .filter(|s| matches!(s.role_kind, DagRunRoleKind::Worker | DagRunRoleKind::Helper))
            .count();
        let verifier_count = manual_slots
            .iter()
            .filter(|s| s.role_kind == DagRunRoleKind::Verifier)
            .count();
        if author_count == 0 || verifier_count == 0 {
            1
        } else {
            let required_for_authors =
                u32::try_from(required_verifier_quorum_for_authors(author_count)).unwrap_or(1);
            let verifier_cap = u32::try_from(verifier_count).unwrap_or(1);
            required_for_authors
                .min(verifier_cap)
                .clamp(1, MAX_DAG_RUN_VERIFIER_QUORUM)
        }
    };

    let title = derive_dag_run_title(
        request.title.as_deref(),
        sanitized.plan_title.as_deref(),
        &sanitized.prompt,
    );
    let start_from_wave_index =
        usize::try_from(request.start_from_wave_index.unwrap_or(0)).unwrap_or(0);
    let prior_wave_context = request
        .prior_wave_context
        .map(|ctx| {
            let (rewritten, _) = sanitize_excluded_model_prescriptions_in(
                &catalog,
                ctx.trim(),
                &combined_excluded,
                &policy_labels,
            );
            clamp_utf8_text(rewritten.trim(), MAX_EVENT_CHUNK_BYTES)
        })
        .filter(|ctx| !ctx.is_empty());

    let prompt_with_team = match sole_leader_team_note {
        Some(note) => format!("{note}\n\n{}", sanitized.prompt),
        None => sanitized.prompt,
    };

    Ok(Ok(ValidatedLaunchInput {
        workspace_id,
        request_id,
        title,
        prompt: prompt_with_team,
        substrate_mode,
        max_members,
        max_spawn_depth,
        max_total_turns,
        required_verifier_quorum,
        coordinator_provider,
        coordinator_model_id,
        coordinator_effect,
        coordinator_objective_override,
        coordinator_persona_skill_id,
        manual_slots,
        excluded_models: effective_request_excluded,
        permissions,
        default_worktree,
        scope: request.scope,
        forge_session_id,
        base_participant_id,
        team_binding,
        organization_id,
        start_from_wave_index,
        prior_wave_context,
        reused_roster_names: request.reused_roster_names,
        acceptance_criteria,
        capture_baseline: request.capture_baseline,
        task_lane,
        convergence_loop,
        turn_context_pack,
        mcp_servers,
    }))
}

/// Persist the launch request's acceptance criteria before any member turn is dispatched.
async fn declare_request_acceptance_criteria(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    validated: &ValidatedLaunchInput,
    dag_run_id: Uuid,
) -> Result<Result<(), DagRunError>, ApiError> {
    if validated.acceptance_criteria.is_empty() {
        return Ok(Ok(()));
    }
    let command = DeclareDagRunAcceptanceCriteriaCommand {
        workspace_id: validated.workspace_id,
        dag_run_id,
        source: DagRunAcceptanceCriterionSource::Request,
        criteria: validated.acceptance_criteria.clone(),
        declared_at_ms: current_timestamp_millis()?,
    };
    let declared = state
        .run_operator_mutation(principal, move |runtime| {
            runtime.declare_dag_run_acceptance_criteria(&command)
        })
        .await?;
    Ok(declared.map(|_| ()))
}

/// Validate requested acceptance criteria (at most 12, unique ids matching
/// `^[a-z0-9][a-z0-9-]{0,31}$`, single-line text of 1..=400 characters after trimming).
fn parse_launch_acceptance_criteria(
    items: &[LaunchAcceptanceCriterionWire],
) -> Result<Vec<DagRunAcceptanceCriterion>, String> {
    let criteria = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            DagRunAcceptanceCriterion::try_new(&item.id, &item.text)
                .map_err(|err| format!("acceptanceCriteria[{index}]: {err}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    validate_acceptance_criteria_list(&criteria)
        .map_err(|err| format!("acceptanceCriteria: {err}"))?;
    Ok(criteria)
}

/// Validate workspace-scoped R2 MCP server definitions (at most 16, unique canonical IDs,
/// clean absolute non-SSD stdio commands, HTTP(S) streamable URLs, and explicit access classes).
pub(crate) fn parse_launch_mcp_servers(
    items: &[LaunchDagRunMcpServerWire],
    excluded_root: Option<&std::path::Path>,
) -> Result<Vec<DagRunMcpServerSpec>, String> {
    if items.len() > MAX_DAG_RUN_MCP_SERVERS {
        return Err(format!(
            "mcpServers exceeds maximum of {MAX_DAG_RUN_MCP_SERVERS} servers"
        ));
    }
    let mut parsed = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        let spec = parse_dag_run_mcp_server_spec_with_excluded(
            &item.server_id,
            &item.transport,
            item.command.as_deref(),
            &item.args,
            item.url.as_deref(),
            &item.access_class,
            excluded_root,
        )
        .map_err(|err| format!("mcpServers[{index}]: {err}"))?;
        parsed.push(spec);
    }
    validate_dag_run_mcp_servers_with_excluded(&parsed, excluded_root)
        .map_err(|err| format!("mcpServers: {err}"))?;
    Ok(parsed)
}

type ParsedManualSlotsOutcome = Result<
    (Option<ParsedManualSlot>, Vec<ParsedManualSlot>),
    DagRunReply<LaunchAutonomousDagRunResponse>,
>;

fn cli_provider_disabled_reply<T>(engine: CliEngine) -> DagRunReply<T> {
    DagRunReply::DomainRejected(
        StatusCode::UNPROCESSABLE_ENTITY,
        DagRunErrorResponse::permanent(
            "CLI_PROVIDER_DISABLED",
            format!("CLI provider '{engine}' is disabled by operator configuration"),
        ),
    )
}

async fn load_effective_model_catalog(
    state: &BackendState,
) -> Arc<heterarchy_orchestration_runtime::dag_run_autonomous::ModelCatalog> {
    match state.model_catalog_store.clone() {
        Some(store) => tokio::task::spawn_blocking(move || store.refresh_blocking())
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_else(active_model_catalog),
        None => active_model_catalog(),
    }
}

#[allow(clippy::too_many_lines)]
fn parse_manual_agent_slots(
    catalog: &heterarchy_orchestration_runtime::dag_run_autonomous::ModelCatalog,
    resolver: &CliExecutableResolver,
    raw_slots: &[LaunchDagRunAgentSlotWire],
    combined_excluded: &[String],
) -> Result<ParsedManualSlotsOutcome, ApiError> {
    const MAX_SLOT_WRITE_FILES: usize = 64;
    const MAX_WRITE_FILE_PATH_BYTES: usize = 512;

    let mut coord_override: Option<ParsedManualSlot> = None;
    let mut parsed = Vec::with_capacity(raw_slots.len());
    let mut role_counts: BTreeMap<&'static str, usize> = BTreeMap::new();
    for slot in raw_slots {
        let role_kind = parse_dag_run_role_kind(slot.role.trim())?;
        let provider = parse_cli_engine(&slot.provider)?;
        if !resolver.is_engine_enabled(provider) {
            return Ok(Err(cli_provider_disabled_reply(provider)));
        }
        let model_id =
            migrate_retired_benchmark_model_id_in(catalog, slot.model_id.trim(), Some(provider));
        if model_id.is_empty() {
            return Err(ApiError::Runtime(RuntimeError::InvalidInput));
        }
        if is_excluded_benchmark_model_id_in(catalog, &model_id, combined_excluded) {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::UNPROCESSABLE_ENTITY,
                DagRunErrorResponse::permanent(
                    "EXCLUDED_MODEL_FORBIDDEN",
                    format!("agent slot model '{model_id}' is excluded by policy"),
                ),
            )));
        }
        let effect = normalize_effect(&slot.effect)?;
        let persona_skill_id = heterarchy_orchestration_sessions::validate_persona_skill_id(
            slot.persona_skill_id.as_deref(),
        )
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
        if slot.write_files.len() > MAX_SLOT_WRITE_FILES {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "UNSAFE_WRITE_FILE_PATH",
                    format!("writeFiles exceeds maximum of {MAX_SLOT_WRITE_FILES} paths"),
                ),
            )));
        }
        let mut write_files = Vec::new();
        for raw_path in &slot.write_files {
            let trimmed = raw_path.trim();
            if trimmed.is_empty() || trimmed.len() > MAX_WRITE_FILE_PATH_BYTES {
                return Ok(Err(DagRunReply::DomainRejected(
                    StatusCode::CONFLICT,
                    DagRunErrorResponse::permanent(
                        "UNSAFE_WRITE_FILE_PATH",
                        "writeFiles path is empty or exceeds 512 bytes",
                    ),
                )));
            }
            let Ok(normalized) = heterarchy_dag_engine::NormalizedRelativePath::try_new(trimmed)
            else {
                return Ok(Err(DagRunReply::DomainRejected(
                    StatusCode::CONFLICT,
                    DagRunErrorResponse::permanent(
                        "UNSAFE_WRITE_FILE_PATH",
                        format!("unsafe relative writeFiles path '{trimmed}'"),
                    ),
                )));
            };
            let path_str = normalized.as_str().to_owned();
            if !write_files.contains(&path_str) {
                write_files.push(path_str);
            }
        }

        if role_kind == DagRunRoleKind::Coordinator {
            if coord_override.is_some() {
                return Err(ApiError::Runtime(RuntimeError::InvalidInput));
            }
            let objective = slot
                .objective
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Coordinate manual 3-Wave Graph execution and verify stage alignment.")
                .to_owned();
            coord_override = Some(ParsedManualSlot {
                roster_name: "coordinator".to_owned(),
                role_kind,
                provider,
                model_id,
                effect,
                objective,
                persona_skill_id,
                allow_subagents: slot.allow_subagents,
                write_files: Vec::new(),
                bound_profile_id: None,
                bound_participant_id: None,
            });
            continue;
        }

        if matches!(
            role_kind,
            DagRunRoleKind::Researcher | DagRunRoleKind::Reviewer | DagRunRoleKind::Synthesizer
        ) && !write_files.is_empty()
        {
            return Ok(Err(DagRunReply::DomainRejected(
                StatusCode::CONFLICT,
                DagRunErrorResponse::permanent(
                    "READ_ONLY_ROLE_WRITE_FORBIDDEN",
                    format!(
                        "read-only role '{}' cannot declare writeFiles",
                        role_kind.as_str()
                    ),
                ),
            )));
        }

        let role_prefix = match role_kind {
            DagRunRoleKind::Worker => "worker",
            DagRunRoleKind::Helper => "helper",
            DagRunRoleKind::Verifier => "verifier",
            DagRunRoleKind::Monitor => "monitor",
            DagRunRoleKind::Coordinator => "coordinator",
            DagRunRoleKind::Researcher => "researcher",
            DagRunRoleKind::Reviewer => "reviewer",
            DagRunRoleKind::Synthesizer => "synthesizer",
        };
        let next_idx = role_counts
            .entry(role_prefix)
            .and_modify(|c| *c = c.saturating_add(1))
            .or_insert(1);
        let roster_name = clamp_utf8_text(
            &format!("{role_prefix}-{next_idx}"),
            MAX_DAG_RUN_ROSTER_NAME_BYTES,
        );
        let objective = slot
            .objective
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or_else(
                || format!("Execute assigned {role_prefix} stage for @{roster_name}."),
                str::to_owned,
            );
        if write_files.is_empty() && role_kind.may_write_workspace() {
            write_files = extract_owned_files_from_brief(&objective);
        }
        parsed.push(ParsedManualSlot {
            roster_name,
            role_kind,
            provider,
            model_id,
            effect,
            objective,
            persona_skill_id,
            allow_subagents: slot.allow_subagents && role_kind != DagRunRoleKind::Synthesizer,
            write_files,
            bound_profile_id: None,
            bound_participant_id: None,
        });
    }
    Ok(Ok((coord_override, parsed)))
}

async fn create_or_replay_launch_run(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    validated: &ValidatedLaunchInput,
    baseline_member_id: Uuid,
) -> Result<Result<DagRunRecord, DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    if let (Some(session_id), Some(scope)) = (validated.forge_session_id, validated.scope.clone()) {
        create_forge_backed_launch_run(
            state,
            principal,
            validated,
            session_id,
            scope,
            baseline_member_id,
        )
        .await
    } else {
        create_standalone_launch_run(state, principal, validated).await
    }
}

async fn create_standalone_launch_run(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    validated: &ValidatedLaunchInput,
) -> Result<Result<DagRunRecord, DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    let (baseline_commit_oid, baseline_tree_blake3) =
        resolve_launch_worktree_anchor(&validated.default_worktree, validated.permissions).await?;
    let created_at_ms = current_timestamp_millis()?;
    let ws_uuid = validated.workspace_id.into_uuid();
    let command = CreateDagRunCommand {
        request_id: validated.request_id,
        workspace_id: validated.workspace_id,
        title: validated.title.clone(),
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: validated.substrate_mode.staffing_policy,
        max_members: validated.max_members,
        max_spawn_depth: validated.max_spawn_depth,
        max_total_turns: validated.max_total_turns,
        required_verifier_quorum: validated.required_verifier_quorum,
        excluded_models: validated.excluded_models.iter().cloned().collect(),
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
                    Some(ws_uuid),
                );
            }
            Ok(Ok(run))
        })
        .await?;
    match outcome {
        Ok(run) => Ok(Ok(run)),
        Err(err) => map_dag_run_error(err).map(Err),
    }
}

#[allow(clippy::too_many_lines)]
async fn create_forge_backed_launch_run(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    validated: &ValidatedLaunchInput,
    session_id: Uuid,
    scope: WorkspaceQueryScope,
    baseline_member_id: Uuid,
) -> Result<Result<DagRunRecord, DagRunReply<LaunchAutonomousDagRunResponse>>, ApiError> {
    require_forge_dag_run_create_access(state, principal, session_id, scope).await?;
    let spec = ForgeDagRunCreateSpec {
        request_id: validated.request_id,
        workspace_id: validated.workspace_id,
        session_id,
        baseline_member_id,
        title: validated.title.clone(),
        execution_plan: ExecutionPlanKind::Graph,
        staffing_policy: validated.substrate_mode.staffing_policy,
        max_members: validated.max_members,
        max_spawn_depth: validated.max_spawn_depth,
        max_total_turns: validated.max_total_turns,
        required_verifier_quorum: validated.required_verifier_quorum,
        excluded_models: validated.excluded_models.iter().cloned().collect(),
    };
    let preflight = match preflight_forge_dag_run_create(state, principal, &spec).await? {
        Ok(preflight) => preflight,
        Err(DagRunReply::DomainRejected(status, err)) => {
            return Ok(Err(DagRunReply::DomainRejected(status, err)));
        }
        Err(DagRunReply::Success(_, replay_resp)) => {
            if let Some(replayed) = try_build_launch_replay_response(
                state,
                principal,
                validated.workspace_id,
                replay_resp.run.dag_run_id,
                None,
                &validated.acceptance_criteria,
            )
            .await?
            {
                return Ok(Err(replayed));
            }
            return Err(ApiError::NotFound);
        }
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
    let ws_uuid = validated.workspace_id.into_uuid();
    let provisioned = match authority
        .dag_run_workspace_provision(
            ForgeDagRunProvisionInput {
                workspace_id: ws_uuid,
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
        Ok(prov) => prov,
        Err(err) => return map_coordinator_bridge_error(err).map(Err),
    };

    state
        .runtime
        .require_operator(principal)
        .map_err(ApiError::Runtime)?;
    let publisher = state.clone();
    let expected_run_id = preflight.dag_run_id();
    let baseline_commit_oid = provisioned.baseline_commit_oid;
    let baseline_tree_blake3 = provisioned.baseline_tree_blake3;
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let run = match runtime.create_forge_dag_run(
                &spec,
                baseline_commit_oid,
                baseline_tree_blake3,
                observed_at_ms,
            )? {
                Ok(run) => run,
                Err(err) => return Ok(Err(err)),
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
                    Some(ws_uuid),
                );
            }
            Ok(Ok(run))
        })
        .await?;
    match outcome {
        Ok(run) => Ok(Ok(run)),
        Err(err) => map_dag_run_error(err).map(Err),
    }
}

#[allow(clippy::too_many_lines)]
async fn bootstrap_launch_roster_and_events(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    validated: &ValidatedLaunchInput,
    run: &DagRunRecord,
    coordinator_member_id: Uuid,
) -> Result<
    Result<
        (
            Vec<DriverMemberSlot>,
            Vec<crate::wire::dag_run::DagRunMemberWire>,
        ),
        DagRunReply<LaunchAutonomousDagRunResponse>,
    >,
    ApiError,
> {
    let dag_run_id = run.dag_run_id();
    let workspace_id = validated.workspace_id;
    let ws_uuid = workspace_id.into_uuid();

    let coordinator_objective = if validated.substrate_mode.is_auto_staffed() {
        append_autonomous_dag_coordinator_brief(
            AUTONOMOUS_COORDINATOR_OBJECTIVE,
            usize::try_from(validated.max_members).unwrap_or(12),
        )
    } else {
        validated
            .coordinator_objective_override
            .clone()
            .unwrap_or_else(|| {
                "Coordinate manual 3-Wave Graph execution and verify stage alignment.".to_owned()
            })
    };

    let mut prebound_profiles: BTreeMap<Uuid, AgentProfileId> = BTreeMap::new();
    let mut prebound_used_ids: BTreeSet<AgentProfileId> = BTreeSet::new();
    let mut slot_specs = Vec::with_capacity(validated.manual_slots.len() + 1);
    if let Some(leader_profile_id) = validated
        .team_binding
        .as_ref()
        .and_then(TeamBindingInput::coordinator_profile_id)
    {
        prebound_profiles.insert(coordinator_member_id, leader_profile_id);
        prebound_used_ids.insert(leader_profile_id);
    } else {
        slot_specs.push(DagRunProfileSlotSpec {
            member_id: coordinator_member_id,
            role_kind: DagRunRoleKind::Coordinator,
            provider: validated.coordinator_provider,
            model_id: validated.coordinator_model_id.clone(),
            effect: validated.coordinator_effect.clone(),
            persona_skill_id: validated.coordinator_persona_skill_id.clone(),
        });
    }

    let mut manual_with_ids = Vec::with_capacity(validated.manual_slots.len());
    for slot in &validated.manual_slots {
        let member_id = Uuid::now_v7();
        if let Some(bound_pid) = slot.bound_profile_id {
            prebound_profiles.insert(member_id, bound_pid);
            prebound_used_ids.insert(bound_pid);
        } else {
            slot_specs.push(DagRunProfileSlotSpec {
                member_id,
                role_kind: slot.role_kind,
                provider: slot.provider,
                model_id: slot.model_id.clone(),
                effect: slot.effect.clone(),
                persona_skill_id: slot.persona_skill_id.clone(),
            });
        }
        manual_with_ids.push((member_id, slot));
    }

    let now_ms = current_timestamp_millis()?;
    let publisher = state.clone();
    let specs_for_resolve = slot_specs.clone();
    let resolved_profiles = state
        .run_operator_mutation(principal, move |runtime| {
            let resolved = resolve_or_create_dag_run_profiles(
                runtime,
                &specs_for_resolve,
                &prebound_used_ids,
                now_ms,
            )?;
            for entry in resolved.values() {
                if entry.created {
                    publisher.publish_state_changed(
                        RealtimeEventKind::AgentProfileStateChanged,
                        entry.profile_id.into_uuid(),
                        u64::try_from(entry.revision).unwrap_or_default(),
                        None,
                    );
                }
            }
            Ok(resolved)
        })
        .await?;

    let mut add_commands = Vec::with_capacity(manual_with_ids.len() + 1);
    let mut driver_members = Vec::with_capacity(manual_with_ids.len() + 1);

    let (coord_profile_id, coord_provider, coord_model_id, coord_effect) =
        if let Some(&pid) = prebound_profiles.get(&coordinator_member_id) {
            (
                pid,
                validated.coordinator_provider,
                validated.coordinator_model_id.clone(),
                validated.coordinator_effect.clone(),
            )
        } else {
            let coord_resolved = resolved_profiles
                .get(&coordinator_member_id)
                .ok_or(ApiError::Unavailable)?;
            (
                coord_resolved.profile_id,
                coord_resolved.provider,
                coord_resolved.model_id.clone(),
                coord_resolved.effect.clone(),
            )
        };
    let coord_identity = build_member_identity_with_participant(
        dag_run_id,
        DagRunRoleKind::Coordinator,
        coord_profile_id,
        0,
        validated
            .team_binding
            .as_ref()
            .map(TeamBindingInput::coordinator_participant_id),
        validated.base_participant_id,
        principal,
    )?;
    add_commands.push(AddDagRunMemberCommand {
        member_id: coordinator_member_id,
        workspace_id,
        dag_run_id,
        roster_name: "coordinator".to_owned(),
        role_kind: DagRunRoleKind::Coordinator,
        parent_member_id: None,
        workspace_mode: DagRunWorkspaceMode::Inherit,
        worktree_path: None,
        identity: coord_identity,
        added_at_ms: now_ms,
    });
    driver_members.push(DriverMemberSlot {
        member_id: coordinator_member_id,
        roster_name: "coordinator".to_owned(),
        role: DagRunRoleKind::Coordinator,
        profile_id: coord_profile_id,
        provider: coord_provider,
        model_id: coord_model_id,
        effect: coord_effect,
        objective: coordinator_objective,
        allow_subagents: false,
        write_files: Vec::new(),
    });

    for (idx, (member_id, slot)) in manual_with_ids.iter().enumerate() {
        let (member_profile_id, member_provider, member_model_id, member_effect) =
            if let Some(&pid) = prebound_profiles.get(member_id) {
                (
                    pid,
                    slot.provider,
                    slot.model_id.clone(),
                    slot.effect.clone(),
                )
            } else {
                let resolved = resolved_profiles
                    .get(member_id)
                    .ok_or(ApiError::Unavailable)?;
                (
                    resolved.profile_id,
                    resolved.provider,
                    resolved.model_id.clone(),
                    resolved.effect.clone(),
                )
            };
        let seat_ordinal = u32::try_from(idx.saturating_add(1)).unwrap_or(1);
        let identity = build_member_identity_with_participant(
            dag_run_id,
            slot.role_kind,
            member_profile_id,
            seat_ordinal,
            slot.bound_participant_id,
            validated.base_participant_id,
            principal,
        )?;
        let workspace_mode = match slot.role_kind {
            DagRunRoleKind::Worker | DagRunRoleKind::Helper => DagRunWorkspaceMode::Share,
            DagRunRoleKind::Coordinator
            | DagRunRoleKind::Verifier
            | DagRunRoleKind::Monitor
            | DagRunRoleKind::Researcher
            | DagRunRoleKind::Reviewer
            | DagRunRoleKind::Synthesizer => DagRunWorkspaceMode::Inherit,
        };
        add_commands.push(AddDagRunMemberCommand {
            member_id: *member_id,
            workspace_id,
            dag_run_id,
            roster_name: slot.roster_name.clone(),
            role_kind: slot.role_kind,
            parent_member_id: Some(coordinator_member_id),
            workspace_mode,
            worktree_path: None,
            identity,
            added_at_ms: now_ms,
        });
        let objective = match slot.persona_skill_id.as_deref() {
            Some(skill_id) => super::persona_charter::append_persona_charter_by_id(
                slot.objective.clone(),
                skill_id,
            ),
            None => slot.objective.clone(),
        };
        driver_members.push(DriverMemberSlot {
            member_id: *member_id,
            roster_name: slot.roster_name.clone(),
            role: slot.role_kind,
            profile_id: member_profile_id,
            provider: member_provider,
            model_id: member_model_id,
            effect: member_effect,
            objective,
            allow_subagents: slot.allow_subagents,
            write_files: slot.write_files.clone(),
        });
    }

    let initial_events = build_initial_event_bodies(validated, &driver_members)?;
    let publisher = state.clone();
    let bootstrap_outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let mut added_records = Vec::with_capacity(add_commands.len());
            for cmd in &add_commands {
                match runtime.add_dag_run_member(cmd)? {
                    Ok(member) => {
                        publisher.publish_state_changed(
                            RealtimeEventKind::DagRunMemberStateChanged,
                            member.member_id(),
                            member.attempt_epoch().max(1),
                            Some(ws_uuid),
                        );
                        added_records.push(member);
                    }
                    Err(err) => return Ok(Err(err)),
                }
            }
            for (idx, body) in initial_events.into_iter().enumerate() {
                let offset = i64::try_from(idx).unwrap_or(0);
                let event_cmd = PostDagRunEventCommand {
                    event_id: Uuid::now_v7(),
                    workspace_id,
                    dag_run_id,
                    author: DagRunEventAuthor::System,
                    body,
                    created_at_ms: now_ms.saturating_add(offset),
                };
                match runtime.post_dag_run_event(&event_cmd)? {
                    Ok(posted) => {
                        if !posted.replayed() {
                            publisher.publish_state_changed(
                                RealtimeEventKind::DagRunEventPosted,
                                posted.event().event_id(),
                                posted.event().seq().max(1),
                                Some(ws_uuid),
                            );
                        }
                    }
                    Err(err) => return Ok(Err(err)),
                }
            }
            let refreshed = match runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? {
                Ok(Some(snap)) => snap.members().to_vec(),
                _ => added_records,
            };
            let wires = project_member_wires(runtime, &refreshed)?;
            Ok(Ok(wires))
        })
        .await?;

    match bootstrap_outcome {
        Ok(wires) => Ok(Ok((driver_members, wires))),
        Err(err) => map_dag_run_error(err).map(Err),
    }
}

fn build_initial_event_bodies(
    validated: &ValidatedLaunchInput,
    driver_members: &[DriverMemberSlot],
) -> Result<Vec<String>, ApiError> {
    let mut events = Vec::new();
    let prompt_with_prior = match validated.prior_wave_context.as_deref() {
        Some(prior_ctx) => format!("[Prior Wave Context]\n{prior_ctx}\n\n{}", validated.prompt),
        None => validated.prompt.clone(),
    };

    let prompt_body = if validated.substrate_mode.is_auto_staffed() {
        let base = append_autonomous_dag_coordinator_brief(
            &prompt_with_prior,
            usize::try_from(validated.max_members).unwrap_or(12),
        );
        let available_personas =
            super::persona_charter::discover_default_installed_persona_skills();
        super::persona_charter::append_available_persona_skills_catalog(base, &available_personas)
    } else if let Some(coord_obj) = validated.coordinator_objective_override.as_deref() {
        let max_prompt = MAX_EVENT_TOTAL_BYTES.saturating_sub(coord_obj.len().saturating_add(512));
        format!(
            "{coord_obj}\n\n{}",
            clamp_utf8_text(&prompt_with_prior, max_prompt)
        )
    } else {
        prompt_with_prior
    };

    let coordinator_chunks = split_event_body_into_chunks(
        "@coordinator",
        &prompt_body,
        "\n\n",
        MAX_EVENT_CHUNK_BYTES,
        MAX_EVENT_CHUNKS,
    )
    .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    events.extend(coordinator_chunks);

    if !validated.substrate_mode.is_auto_staffed() {
        let reused_keys: BTreeSet<String> = validated
            .reused_roster_names
            .iter()
            .map(|s| s.trim().trim_start_matches('@').to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        for slot in driver_members
            .iter()
            .filter(|m| matches!(m.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper))
        {
            if reused_keys.contains(&slot.roster_name.to_ascii_lowercase()) {
                continue;
            }
            let header = format!("@{}", slot.roster_name);
            let brief = format!(
                "{}\n\n[User Request Context]\n{}",
                slot.objective,
                clamp_utf8_text(&validated.prompt, MAX_EVENT_CHUNK_BYTES / 2)
            );
            let chunks = split_event_body_into_chunks(
                &header,
                &brief,
                "\n",
                MAX_EVENT_CHUNK_BYTES,
                MAX_EVENT_CHUNKS,
            )
            .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
            events.extend(chunks);
        }
    }

    Ok(events)
}

struct TurnContextPackCleanupGuard {
    dispatcher: Arc<heterarchy_orchestration_runtime::DagRunRuntimeDispatcher>,
    dag_run_id: Uuid,
}

impl Drop for TurnContextPackCleanupGuard {
    fn drop(&mut self) {
        self.dispatcher.clear_turn_context_pack(self.dag_run_id);
    }
}

fn spawn_launched_graph_driver(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    validated: &ValidatedLaunchInput,
    run: &DagRunRecord,
    driver_members: Vec<DriverMemberSlot>,
) -> Result<(), ApiError> {
    let dag_run_id = run.dag_run_id();
    let lease_policy = RuntimePolicy::default().lease;
    let base_ctx = build_driver_context_template(
        state,
        principal,
        run,
        validated.prompt.clone(),
        validated.excluded_models.clone(),
        validated.default_worktree.clone(),
        validated.permissions,
        validated.forge_session_id,
        validated.base_participant_id,
        lease_policy,
    );
    let mut base_ctx = base_ctx;
    base_ctx.capture_baseline = validated.capture_baseline;
    base_ctx.task_lane = validated.task_lane;
    base_ctx.convergence_loop = validated.convergence_loop;
    base_ctx.mcp_servers.clone_from(&validated.mcp_servers);
    let is_auto = validated.substrate_mode.is_auto_staffed();
    let start_from_wave_index = validated.start_from_wave_index;
    let reused_roster_names = validated.reused_roster_names.clone();
    let cleanup_dispatcher = state.dag_run_dispatcher.clone();

    let _ = state
        .dag_run_drivers
        .spawn_driver(dag_run_id, move |token| async move {
            let _context_pack_guard = TurnContextPackCleanupGuard {
                dispatcher: cleanup_dispatcher,
                dag_run_id,
            };
            let mut ctx = base_ctx;
            ctx.cancellation = token;
            if is_auto && driver_members.len() <= 1 {
                let coordinator = driver_members.into_iter().next()?;
                Box::pin(run_autonomous_graph_lifecycle(ctx, coordinator)).await
            } else {
                Box::pin(run_manual_graph_lifecycle(
                    ctx,
                    driver_members,
                    start_from_wave_index,
                    &reused_roster_names,
                ))
                .await
            }
        })?;
    Ok(())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn spawn_resumed_graph_driver(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    snapshot: &heterarchy_orchestration_operations::DagRunSnapshot,
    events: &[DagRunEventRecord],
    preferences: &BTreeMap<AgentProfileId, heterarchy_orchestration_sessions::ExecutionPreference>,
    permissions: ExecutionPermissions,
    default_worktree: ForgeWorktreeRef,
    extra_excluded_models: Vec<String>,
    forge_session_id: Option<Uuid>,
) -> Result<(), ApiError> {
    let run = snapshot.run();
    let dag_run_id = run.dag_run_id();
    let workspace_id = run.workspace_id();
    let ws_uuid = workspace_id.into_uuid();

    let mut excluded_set: BTreeSet<String> = run.excluded_models().iter().cloned().collect();
    excluded_set.extend(extra_excluded_models);
    let excluded_models: Vec<String> = excluded_set.into_iter().collect();

    let base_participant_id = snapshot
        .members()
        .iter()
        .find(|m| m.role_kind() == DagRunRoleKind::Coordinator)
        .or_else(|| snapshot.members().first())
        .map_or_else(Uuid::now_v7, |m| m.identity().participant_id());

    let mut slots = Vec::new();
    let mut completed_roster_names = Vec::new();
    for member in snapshot
        .members()
        .iter()
        .filter(|m| m.member_state() != DagRunMemberState::Killed)
    {
        let Some(slot) = hydrate_driver_slot(member, preferences, events) else {
            continue;
        };
        if member.turns_used() > 0 && member.member_state() == DagRunMemberState::Waiting {
            completed_roster_names.push(slot.roster_name.clone());
        }
        slots.push(slot);
    }
    if slots.is_empty() {
        return Ok(());
    }

    let coordinator_record = snapshot
        .members()
        .iter()
        .find(|m| m.role_kind() == DagRunRoleKind::Coordinator);
    let non_coordinator_count = snapshot
        .members()
        .iter()
        .filter(|m| {
            m.role_kind() != DagRunRoleKind::Coordinator
                && m.member_state() != DagRunMemberState::Killed
        })
        .count();
    let is_fresh_coordinator_turn =
        non_coordinator_count == 0 && coordinator_record.is_some_and(|c| c.turns_used() == 0);

    let persisted_mode = ExecutionSubstrateMode::new(run.execution_plan(), run.staffing_policy());
    let route = classify_resume_route(persisted_mode, is_fresh_coordinator_turn);

    // Ensure pending members that must run on resume are WakeQueued before spawning the driver.
    let wake_mentions: Vec<String> = match route {
        SubstrateResumeRoute::AutonomousDagFresh => coordinator_record
            .filter(|c| c.member_state() != DagRunMemberState::WakeQueued)
            .map(|c| format!("@{}", c.roster_name()))
            .into_iter()
            .collect(),
        SubstrateResumeRoute::StagedDagWavesRemaining => snapshot
            .members()
            .iter()
            .filter(|m| {
                m.member_state() == DagRunMemberState::Waiting
                    && m.turns_used() == 0
                    && matches!(
                        m.role_kind(),
                        DagRunRoleKind::Coordinator
                            | DagRunRoleKind::Worker
                            | DagRunRoleKind::Helper
                    )
            })
            .map(|m| format!("@{}", m.roster_name()))
            .collect(),
    };
    if !wake_mentions.is_empty() {
        let now_ms = current_timestamp_millis()?;
        let body = format!(
            "{}\nResume DAG-run execution from durable checkpoint.",
            wake_mentions.join(" ")
        );
        let publisher = state.clone();
        state
            .run_operator_mutation(principal, move |runtime| {
                let cmd = PostDagRunEventCommand {
                    event_id: Uuid::now_v7(),
                    workspace_id,
                    dag_run_id,
                    author: DagRunEventAuthor::System,
                    body,
                    created_at_ms: now_ms,
                };
                if let Ok(posted) = runtime.post_dag_run_event(&cmd)?
                    && !posted.replayed()
                {
                    publisher.publish_state_changed(
                        RealtimeEventKind::DagRunEventPosted,
                        posted.event().event_id(),
                        posted.event().seq().max(1),
                        Some(ws_uuid),
                    );
                }
                Ok(())
            })
            .await?;
    }

    let original_prompt = recover_original_prompt(events, run.title());
    let recovered_baseline = recover_acceptance_baseline(events);
    let dispatcher_for_spec = state.dag_run_dispatcher.clone();
    let (recovered_convergence_loop, persisted_max_round_ordinal) = state
        .run_catalog(move |_runtime| {
            let Some(proj) = dispatcher_for_spec
                .load_convergence_projection(workspace_id, dag_run_id)
                .ok()
            else {
                return Ok((None, 0));
            };
            let spec = proj.convergence_loop.and_then(|s| {
                ConvergenceLoopSpec::try_new(s.max_rounds, s.require_reviewer_gate).ok()
            });
            let max_round = proj
                .rounds
                .iter()
                .map(|r| r.round_ordinal)
                .max()
                .unwrap_or(0);
            Ok((spec, max_round))
        })
        .await
        .unwrap_or((None, 0));
    let lease_policy = RuntimePolicy::default().lease;
    let mut base_ctx = build_driver_context_template(
        state,
        principal,
        run,
        original_prompt,
        excluded_models,
        default_worktree,
        permissions,
        forge_session_id,
        base_participant_id,
        lease_policy,
    );
    base_ctx.recovered_baseline = recovered_baseline;
    base_ctx.convergence_loop = recovered_convergence_loop;
    base_ctx.convergence_round_cursor = Arc::new(AtomicU32::new(
        persisted_max_round_ordinal.saturating_add(1),
    ));
    let cleanup_dispatcher = state.dag_run_dispatcher.clone();

    let _ = state
        .dag_run_drivers
        .spawn_driver(dag_run_id, move |token| async move {
            let _context_pack_guard = TurnContextPackCleanupGuard {
                dispatcher: cleanup_dispatcher,
                dag_run_id,
            };
            let mut ctx = base_ctx;
            ctx.cancellation = token;
            match route {
                SubstrateResumeRoute::AutonomousDagFresh => {
                    let coordinator = slots
                        .into_iter()
                        .find(|s| s.role == DagRunRoleKind::Coordinator)?;
                    Box::pin(run_autonomous_graph_lifecycle(ctx, coordinator)).await
                }
                SubstrateResumeRoute::StagedDagWavesRemaining => {
                    Box::pin(run_manual_graph_lifecycle(
                        ctx,
                        slots,
                        0,
                        &completed_roster_names,
                    ))
                    .await
                }
            }
        })?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn build_driver_context_template(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    run: &DagRunRecord,
    original_prompt: String,
    excluded_models: Vec<String>,
    default_worktree: ForgeWorktreeRef,
    permissions: ExecutionPermissions,
    forge_session_id: Option<Uuid>,
    base_participant_id: Uuid,
    lease_policy: heterarchy_contracts::LeasePolicy,
) -> DagRunDriverContext {
    DagRunDriverContext {
        state: state.clone(),
        principal,
        workspace_id: run.workspace_id(),
        dag_run_id: run.dag_run_id(),
        staffing_policy: run.staffing_policy(),
        baseline_commit_oid: run.baseline_commit_oid().clone(),
        baseline_tree_blake3: run.baseline_tree_blake3(),
        required_verifier_quorum: run.required_verifier_quorum(),
        max_members: usize::try_from(run.max_members()).unwrap_or(12),
        max_total_turns: usize::try_from(run.max_total_turns()).unwrap_or(64),
        original_prompt,
        excluded_models,
        default_worktree,
        permissions,
        forge_session_id,
        activity_id: ActivityId::from_uuid(Uuid::now_v7()),
        lease_id: Uuid::now_v7(),
        lease_policy,
        lease_revision: Arc::new(AtomicU64::new(0)),
        lease_expires_at_ms: Arc::new(AtomicI64::new(0)),
        base_participant_id,
        base_principal: principal,
        cancellation: tokio_util::sync::CancellationToken::new(),
        capture_baseline: None,
        recovered_baseline: None,
        task_lane: None,
        convergence_loop: None,
        convergence_round_cursor: Arc::new(AtomicU32::new(1)),
        mcp_servers: Vec::new(),
    }
}

fn hydrate_driver_slot(
    member: &DagRunMemberRecord,
    preferences: &BTreeMap<AgentProfileId, heterarchy_orchestration_sessions::ExecutionPreference>,
    events: &[DagRunEventRecord],
) -> Option<DriverMemberSlot> {
    let profile_id = member.identity().profile_id();
    let pref = preferences.get(&profile_id)?;
    let mention_prefix = format!("@{}", member.roster_name());
    let objective = events
        .iter()
        .find(|ev| {
            ev.body()
                .lines()
                .next()
                .is_some_and(|first| first.trim().eq_ignore_ascii_case(&mention_prefix))
        })
        .map_or_else(
            || format!("Execute assigned role for @{}.", member.roster_name()),
            |ev| ev.body().to_owned(),
        );
    let write_files = if member.role_kind().may_write_workspace() {
        extract_owned_files_from_brief(&objective)
    } else {
        Vec::new()
    };
    Some(DriverMemberSlot {
        member_id: member.member_id(),
        roster_name: member.roster_name().to_owned(),
        role: member.role_kind(),
        profile_id,
        provider: pref.cli_engine(),
        model_id: pref.preferred_model().to_owned(),
        effect: pref.preferred_reasoning().unwrap_or("high").to_owned(),
        objective,
        allow_subagents: false,
        write_files,
    })
}

/// Recover the latest SYSTEM `[baseline]` acceptance baseline from durable events.
fn recover_acceptance_baseline(events: &[DagRunEventRecord]) -> Option<String> {
    events
        .iter()
        .rev()
        .filter(|ev| ev.author_kind() == DagRunEventAuthorKind::System)
        .find_map(|ev| {
            ev.body()
                .strip_prefix(BASELINE_EVENT_HEADER)
                .and_then(|rest| rest.strip_prefix('\n'))
                .map(str::trim)
                .filter(|baseline| !baseline.is_empty())
                .map(str::to_owned)
        })
}

fn recover_original_prompt(events: &[DagRunEventRecord], fallback_title: &str) -> String {
    events
        .iter()
        .find(|ev| {
            ev.author_kind() == DagRunEventAuthorKind::System
                && ev.body().starts_with("@coordinator")
        })
        .map_or_else(
            || fallback_title.to_owned(),
            |ev| {
                ev.body()
                    .strip_prefix("@coordinator")
                    .map_or_else(|| ev.body().to_owned(), |rest| rest.trim().to_owned())
            },
        )
}

async fn resolve_launch_worktree_anchor(
    worktree: &ForgeWorktreeRef,
    permissions: ExecutionPermissions,
) -> Result<(DagRunCommitOid, [u8; 32]), ApiError> {
    if worktree.as_path().is_dir() {
        return capture_worktree_anchor_async(worktree.as_path().to_path_buf()).await;
    }
    if !permissions.allow_workspace_write() {
        return derive_readonly_path_anchor(worktree.as_path());
    }
    Err(ApiError::Runtime(RuntimeError::InvalidInput))
}

pub(crate) fn parse_launch_worktree(
    raw: &str,
) -> Result<Result<ForgeWorktreeRef, DagRunErrorResponse>, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    match ForgeWorktreeRef::new(PathBuf::from(trimmed)) {
        Ok(valid) => Ok(Ok(valid)),
        Err(
            heterarchy_orchestration_operations::SnapshotValidationError::ForbiddenSsdBuildWorktree,
        ) => Ok(Err(DagRunErrorResponse::permanent(
            "FORBIDDEN_SSD_BUILD_WORKTREE",
            "DAG-run worktrees under /Volumes/256.SSD/RustBuild are strictly forbidden",
        ))),
        Err(_) => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

fn parse_cli_engine(raw: &str) -> Result<CliEngine, ApiError> {
    CliEngine::parse(raw.trim()).map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))
}

fn normalize_effect(raw: &str) -> Result<String, ApiError> {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "" => Ok("high".to_owned()),
        "low" | "medium" | "high" | "xhigh" | "extra" | "max" => Ok(normalized),
        _ => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

fn derive_dag_run_title(
    explicit_title: Option<&str>,
    plan_title: Option<&str>,
    prompt: &str,
) -> String {
    if let Some(title) = explicit_title.map(str::trim).filter(|s| !s.is_empty()) {
        return clamp_utf8_text(title, MAX_DAG_RUN_TITLE_BYTES);
    }
    if let Some(title) = plan_title.map(str::trim).filter(|s| !s.is_empty()) {
        return clamp_utf8_text(title, MAX_DAG_RUN_TITLE_BYTES);
    }
    let first_line = prompt
        .lines()
        .map(|line| line.trim().trim_start_matches('#').trim())
        .find(|line| !line.is_empty() && !line.starts_with('['))
        .unwrap_or(DEFAULT_DAG_RUN_TITLE);
    let compact = first_line.split_whitespace().collect::<Vec<_>>().join(" ");
    let candidate = if compact.is_empty() {
        DEFAULT_DAG_RUN_TITLE
    } else {
        compact.as_str()
    };
    clamp_utf8_text(candidate, MAX_DAG_RUN_TITLE_BYTES.min(96))
}

#[cfg(test)]
mod tests;
