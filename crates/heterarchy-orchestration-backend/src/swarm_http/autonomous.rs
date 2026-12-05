//! HTTP handlers for native backend Autonomous Swarm execution:
//! `POST .../swarms/launch`, `POST .../swarms/{id}/pause`, and
//! `POST .../swarms/{id}/resume`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
};
use forge_domain::{ActivityId, AuthenticatedPrincipal, WorkspaceId};
use heterarchy_orchestration_operations::{
    AddSwarmMemberCommand, CreateSwarmRunCommand, ForgeSwarmRunCreateSpec, ForgeWorktreeRef,
    MAX_EXCLUDED_MODEL_ID_BYTES, MAX_EXCLUDED_MODELS, MAX_SWARM_BOARD_PAGE_SIZE,
    MAX_SWARM_TITLE_BYTES, MessageContext, PostSwarmMessageCommand, ReadSwarmBoardQuery,
    SWARM_MAIN_CHANNEL_NAME, SnapshotValidationError, SwarmCommitOid, SwarmError,
    SwarmMemberRecord, SwarmMemberState, SwarmMessageAuthor, SwarmRoleKind, SwarmRunMode,
    SwarmRunRecord, SwarmRunState, SwarmWorkspaceMode, is_safe_relative_repo_path,
};
use heterarchy_orchestration_runtime::swarm_autonomous::{
    MAX_BOARD_CHUNK_BYTES, MAX_BOARD_MESSAGE_CHUNKS, MAX_BOARD_TOTAL_BYTES, ModelCatalog,
    PickBestAllowedModelParams, RecruitedMemberRole, ResolveModelPolicyLabelsParams,
    SwarmProfileSlotSpec, active_model_catalog, append_autonomous_dag_coordinator_brief,
    canonicalize_benchmark_model_id_in, clamp_utf8_text, count_explicit_worker_slices_in_prose,
    detect_available_cli_providers, find_benchmark_model_in, has_dag_harness_marker,
    is_excluded_benchmark_model_id_in, is_retired_benchmark_model_id,
    migrate_retired_benchmark_model_id_in, pick_best_allowed_model_for_role_in,
    required_verifier_quorum_for_authors, resolve_active_model_policy_labels_in,
    resolve_or_create_swarm_profiles, sanitize_excluded_model_prescriptions_in,
    split_board_body_into_chunks, unwrap_and_sanitize_swarm_prompt_in,
};
use heterarchy_orchestration_runtime::{OrchestrationRuntime, RuntimeError};
use heterarchy_orchestration_sessions::CliEngine;
use uuid::Uuid;

use crate::coordinator_authority::ForgeSwarmProvisionInput;
use crate::realtime::RealtimeEventKind;
use crate::swarm_driver::autonomous::{
    AutonomousLoopState, resume_autonomous_swarm_from_state, run_autonomous_swarm_lifecycle,
};
use crate::swarm_driver::context::{DriverMemberSlot, SwarmDriverContext, build_member_identity};
use crate::swarm_driver::staged_waves::{
    run_autonomous_dag_waves_lifecycle, run_manual_roster_lifecycle, run_manual_staged_dag_waves,
};
use crate::swarm_driver::{SwarmDriverStatus, SwarmExecutionStyle};
use crate::wire::WorkspaceQueryScope;
use crate::wire::swarm::{
    LaunchAutonomousSwarmRequest, LaunchAutonomousSwarmResponse, LaunchSwarmAgentSlotWire,
    PauseAutonomousSwarmRequest, ResumeAutonomousSwarmRequest, SwarmChannelWire,
    SwarmDriverControlResponse, SwarmErrorResponse, SwarmRunWire, resolve_launch_permissions,
};
use crate::{ApiError, BackendState, canonical_uuid, current_timestamp_millis};

use super::error_mapping::{SwarmReply, map_swarm_error};
use super::forge_bridge;
use super::projections::{project_member_wires, resolve_swarm_driver_projection};
use super::{SWARM_ABORT_TERMINATION_WAIT, authorize_run_scope, authorize_workspace_scope};

const MAX_LAUNCH_AGENTS: u32 = 12;
const MAX_SLOT_WRITE_FILES: usize = 64;
const MAX_SLOT_WRITE_FILE_PATH_BYTES: usize = 512;
const DEFAULT_BASELINE_COMMIT_HEX: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const DEFAULT_BASELINE_TREE_BLAKE3: [u8; 32] = [0xbb; 32];
const AUTONOMOUS_COORDINATOR_OBJECTIVE: &str = "Decompose goal into disjoint sub-tasks, recruit only needed specialist workers/verifiers within member cap, decide routine engineering/copy/refactoring choices autonomously without asking the user, emit a ```swarm-user-decision JSON block ONLY when a genuine policy/scope/intervention decision requires user approval, enforce scoped minimal verification (modified crates/files only; never blind make test / cargo test --workspace), and synthesize a concise final result.";

struct PlannedRosterSlot {
    member_id: Uuid,
    roster_name: String,
    role: SwarmRoleKind,
    provider: CliEngine,
    model_id: String,
    effect: String,
    objective: String,
    allow_subagents: bool,
}

struct LaunchBootstrapPlan {
    roster: Vec<PlannedRosterSlot>,
    board_chunks: Vec<String>,
    max_members: u32,
    max_spawn_depth: u8,
    max_total_turns: u64,
    required_verifier_quorum: u32,
    is_autonomous_dag: bool,
}

/// `POST /v1/workspaces/{workspace_id}/swarms/launch` -> `201 Created` (or `200 OK` on replay).
#[allow(clippy::too_many_lines)]
pub(super) async fn launch_autonomous_swarm(
    State(state): State<BackendState>,
    Path(workspace_path): Path<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<LaunchAutonomousSwarmRequest>,
) -> Result<SwarmReply<LaunchAutonomousSwarmResponse>, ApiError> {
    let workspace_id = authorize_workspace_scope(&state, principal, &workspace_path)?;
    let workspace_uuid = workspace_id.into_uuid();
    let request_id = canonical_uuid(&request.request_id)?;
    let prompt = request.prompt.trim().to_owned();
    if prompt.is_empty() || !(1..=MAX_LAUNCH_AGENTS).contains(&request.count) {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    validate_excluded_models_wire(&request.excluded_models)?;
    if let Err(rejected) = validate_slot_write_files(&request.agent_slots) {
        return Ok(SwarmReply::DomainRejected(StatusCode::CONFLICT, rejected));
    }
    let catalog = active_model_catalog();
    let execution_style = SwarmExecutionStyle::parse_optional(request.execution_style.as_deref())?;
    let mode = request.mode.to_domain()?;
    let coordinator_provider = CliEngine::parse(request.coordinator_provider.trim())
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    let coordinator_model_id = migrate_retired_benchmark_model_id_in(
        &catalog,
        request.coordinator_model_id.trim(),
        Some(coordinator_provider),
    );
    let coordinator_effect = request.coordinator_effect.trim().to_owned();
    if coordinator_model_id.is_empty()
        || is_retired_benchmark_model_id(&coordinator_model_id)
        || coordinator_effect.is_empty()
    {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    let permissions = resolve_launch_permissions(
        request.approval_mode.as_deref(),
        request.permissions.as_ref(),
    )?;
    let default_worktree = match parse_launch_worktree(&request.default_worktree_path)? {
        Ok(valid) => valid,
        Err(rejected) => return Ok(SwarmReply::DomainRejected(StatusCode::CONFLICT, rejected)),
    };
    let forge_session_id = request
        .forge_session_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    if forge_session_id.is_some() && state.coordinator_authority.is_none() {
        return Err(ApiError::Unavailable);
    }
    let participant_id = match request.participant_id.as_deref() {
        Some(raw) => canonical_uuid(raw)?,
        None => Uuid::now_v7(),
    };
    if let Some(scope) = &request.scope {
        crate::app_support::validate_workspace_reference(scope, forge_session_id)?;
        if scope.workspace_id != workspace_uuid {
            return Err(ApiError::InvalidIdentity);
        }
        state.workspace_scope_proof(scope.clone()).await?;
    }

    // Fast path: idempotent replay for an already launched requestId.
    if let Some(existing_run_id) = state
        .swarm_drivers
        .lookup_launch_replay(workspace_uuid, request_id)
        && let Some(replay_resp) =
            load_launch_replay_response(&state, principal, workspace_id, existing_run_id).await?
    {
        return Ok(SwarmReply::Success(StatusCode::OK, replay_resp));
    }

    let workspace_excluded = state
        .run_catalog(move |runtime| runtime.get_workspace_excluded_models(workspace_id))
        .await?;
    let mut effective_excluded: Vec<String> = request
        .excluded_models
        .iter()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();
    for item in workspace_excluded {
        if !effective_excluded.contains(&item) {
            effective_excluded.push(item);
        }
    }
    if is_excluded_benchmark_model_id_in(&catalog, &coordinator_model_id, &effective_excluded) {
        return Ok(SwarmReply::DomainRejected(
            StatusCode::CONFLICT,
            SwarmErrorResponse::permanent(
                "MODEL_EXCLUDED",
                format!("coordinator model '{coordinator_model_id}' is excluded by policy"),
            ),
        ));
    }

    let available_providers = state
        .process_runner
        .current_resolver()
        .map(|resolver| detect_available_cli_providers(&resolver))
        .unwrap_or_default();

    let count_usize = usize::try_from(request.count).unwrap_or(1);
    let is_autonomous_dag = execution_style == SwarmExecutionStyle::StagedDagWaves
        && (request.agent_slots.is_empty()
            || (request.agent_slots.len() == 1
                && parse_launch_slot_role(&request.agent_slots[0].role)?
                    == SwarmRoleKind::Coordinator));
    let pre_resolved_manual_roster =
        if execution_style == SwarmExecutionStyle::Autonomous || is_autonomous_dag {
            None
        } else {
            Some(build_manual_roster_slots(
                &catalog,
                count_usize,
                coordinator_provider,
                &coordinator_model_id,
                &coordinator_effect,
                &request.agent_slots,
                &effective_excluded,
                &available_providers,
            )?)
        };
    let explicit_worker_model_id = pre_resolved_manual_roster.as_deref().and_then(|roster| {
        roster
            .iter()
            .find(|slot| matches!(slot.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
            .map(|slot| slot.model_id.as_str())
    });
    let explicit_verifier_model_id = pre_resolved_manual_roster.as_deref().and_then(|roster| {
        roster
            .iter()
            .find(|slot| slot.role == SwarmRoleKind::Verifier)
            .map(|slot| slot.model_id.as_str())
    });
    let policy_labels = resolve_active_model_policy_labels_in(
        &catalog,
        &ResolveModelPolicyLabelsParams {
            coordinator_provider,
            coordinator_model_id: &coordinator_model_id,
            coordinator_effect: &coordinator_effect,
            explicit_worker_model_id,
            explicit_verifier_model_id,
            excluded_models: &effective_excluded,
            available_providers: &available_providers,
        },
    );
    let sanitized_prompt =
        unwrap_and_sanitize_swarm_prompt_in(&catalog, &prompt, &effective_excluded, &policy_labels);
    let prompt = sanitized_prompt.prompt;
    if prompt.trim().is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    let sanitized_prior_wave_context = request.prior_wave_context.as_deref().map(|raw_prior| {
        sanitize_excluded_model_prescriptions_in(
            &catalog,
            raw_prior,
            &effective_excluded,
            &policy_labels,
        )
        .0
    });

    let plan = build_launch_bootstrap_plan(
        &catalog,
        execution_style,
        count_usize,
        coordinator_provider,
        &coordinator_model_id,
        &coordinator_effect,
        &request.agent_slots,
        pre_resolved_manual_roster,
        &prompt,
        request.start_from_wave_index,
        sanitized_prior_wave_context.as_deref(),
        is_autonomous_dag,
    )?;

    let explicit_title = request
        .title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .or(sanitized_prompt.plan_title.as_deref());
    let title = derive_run_title(explicit_title, &prompt);
    let baseline_member_id = plan
        .roster
        .first()
        .map(|slot| slot.member_id)
        .ok_or(ApiError::Runtime(RuntimeError::InvalidInput))?;
    let run_excluded_set: BTreeSet<String> = request
        .excluded_models
        .iter()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();

    let created_run_pair = if let (Some(sid), Some(scope)) = (forge_session_id, &request.scope) {
        create_forge_backed_run(
            &state,
            principal,
            ForgeSwarmRunCreateSpec {
                request_id,
                workspace_id,
                session_id: sid,
                baseline_member_id,
                title,
                mode,
                max_members: plan.max_members,
                max_spawn_depth: plan.max_spawn_depth,
                max_total_turns: plan.max_total_turns,
                required_verifier_quorum: plan.required_verifier_quorum,
                allow_worker_all_mention: false,
                excluded_models: run_excluded_set,
            },
            scope.clone(),
        )
        .await?
    } else {
        create_standalone_run(
            &state,
            principal,
            workspace_id,
            request_id,
            title,
            mode,
            &plan,
            run_excluded_set,
        )
        .await?
    };

    let (run, main_channel) = match created_run_pair {
        Ok(pair) => pair,
        Err(reply) => return Ok(reply),
    };
    let swarm_run_id = run.swarm_run_id();
    state
        .swarm_drivers
        .record_launch_replay(workspace_uuid, request_id, swarm_run_id);

    // Durable replay (e.g. after restart): return existing members & status without re-bootstrapping.
    if run.replayed()
        && let Some(replay_resp) =
            load_launch_replay_response(&state, principal, workspace_id, swarm_run_id).await?
    {
        return Ok(SwarmReply::Success(StatusCode::OK, replay_resp));
    }

    let bootstrapped = bootstrap_initial_roster_and_board(
        &state,
        principal,
        workspace_id,
        &run,
        main_channel.channel_id(),
        main_channel.name(),
        participant_id,
        &plan,
    )
    .await;

    let (driver_members, member_wires) = match bootstrapped {
        Ok(Ok(result)) => result,
        Ok(Err(swarm_err)) => {
            abort_failed_bootstrap_run(&state, principal, workspace_id, swarm_run_id).await;
            return map_swarm_error(swarm_err);
        }
        Err(api_err) => {
            abort_failed_bootstrap_run(&state, principal, workspace_id, swarm_run_id).await;
            return Err(api_err);
        }
    };

    let is_autonomous_dag = plan.is_autonomous_dag;
    let start_from_wave_index =
        usize::try_from(request.start_from_wave_index.unwrap_or(0)).unwrap_or(0);
    let reused_roster_names = request.reused_roster_names;
    let driver_max_members = usize::try_from(run.max_members()).unwrap_or(1);
    let driver_max_turns = usize::try_from(run.max_total_turns()).unwrap_or(12);
    let driver_state = state.clone();
    let driver_run_mode = run.mode();
    let driver_baseline_commit = run.baseline_commit_oid().clone();
    let driver_baseline_tree = run.baseline_tree_blake3();
    let driver_required_quorum = run.required_verifier_quorum();
    let main_channel_id = main_channel.channel_id();
    let main_channel_name = main_channel.name().to_owned();
    let driver_excluded = effective_excluded;

    let _spawned = state
        .swarm_drivers
        .spawn_driver(swarm_run_id, move |cancellation| {
            let ctx = SwarmDriverContext {
                state: driver_state,
                principal,
                workspace_id,
                swarm_run_id,
                main_channel_id,
                main_channel_name,
                run_mode: driver_run_mode,
                baseline_commit_oid: driver_baseline_commit,
                baseline_tree_blake3: driver_baseline_tree,
                required_verifier_quorum: driver_required_quorum,
                max_members: driver_max_members,
                max_total_turns: driver_max_turns,
                original_prompt: prompt,
                excluded_models: driver_excluded,
                default_worktree,
                permissions,
                forge_session_id,
                activity_id: ActivityId::from_uuid(Uuid::now_v7()),
                lease_id: Uuid::now_v7(),
                base_participant_id: participant_id,
                base_principal: principal,
                cancellation,
            };
            async move {
                match execution_style {
                    SwarmExecutionStyle::Autonomous => {
                        let coordinator = driver_members
                            .into_iter()
                            .find(|m| m.role == SwarmRoleKind::Coordinator)?;
                        run_autonomous_swarm_lifecycle(ctx, coordinator).await
                    }
                    SwarmExecutionStyle::StagedDagWaves if is_autonomous_dag => {
                        let coordinator = driver_members
                            .into_iter()
                            .find(|m| m.role == SwarmRoleKind::Coordinator)?;
                        run_autonomous_dag_waves_lifecycle(ctx, coordinator).await
                    }
                    SwarmExecutionStyle::StagedDagWaves => {
                        run_manual_staged_dag_waves(
                            ctx,
                            driver_members,
                            start_from_wave_index,
                            &reused_roster_names,
                        )
                        .await
                    }
                    SwarmExecutionStyle::ManualRoster => {
                        run_manual_roster_lifecycle(ctx, driver_members).await
                    }
                }
            }
        })?;

    let (driver_status, _) = state
        .swarm_drivers
        .status_and_disposition(swarm_run_id, run.state());

    Ok(SwarmReply::Success(
        StatusCode::CREATED,
        LaunchAutonomousSwarmResponse {
            run: SwarmRunWire::from(&run),
            main_channel: SwarmChannelWire::from(&main_channel),
            members: member_wires,
            driver_status: driver_status.as_str().to_owned(),
            replayed: false,
        },
    ))
}

/// `POST /v1/workspaces/{workspace_id}/swarms/{swarm_run_id}/pause` -> `200 OK`.
pub(super) async fn pause_autonomous_swarm(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<PauseAutonomousSwarmRequest>,
) -> Result<SwarmReply<SwarmDriverControlResponse>, ApiError> {
    let (workspace_id, swarm_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    if let Some(raw_req_id) = request.request_id.as_deref() {
        let _ = canonical_uuid(raw_req_id)?;
    }

    let pre_snapshot = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)
        })
        .await?;
    let pre_snapshot = match pre_snapshot {
        Ok(Some(snap)) => snap,
        Ok(None) => return Err(ApiError::NotFound),
        Err(err) => return map_swarm_error(err),
    };
    let pre_states: BTreeMap<Uuid, (SwarmMemberState, u64)> = pre_snapshot
        .members()
        .iter()
        .map(|m| (m.member_id(), (m.member_state(), m.attempt_epoch())))
        .collect();

    if pre_snapshot.run().state() == SwarmRunState::Active {
        state
            .swarm_drivers
            .pause_driver(
                swarm_run_id,
                &state.swarm_dispatcher,
                SWARM_ABORT_TERMINATION_WAIT,
            )
            .await;
    }

    let ws_uuid = workspace_id.into_uuid();
    let publisher = state.clone();
    let drivers = state.swarm_drivers.clone();
    let post = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snap = match runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => return Ok(Err(SwarmError::NotFound("swarm run"))),
                Err(err) => return Ok(Err(err)),
            };
            for member in snap.members() {
                let current = (member.member_state(), member.attempt_epoch());
                if pre_states.get(&member.member_id()) != Some(&current) {
                    publisher.publish_state_changed(
                        RealtimeEventKind::SwarmMemberStateChanged,
                        member.member_id(),
                        member.attempt_epoch().max(1),
                        Some(ws_uuid),
                    );
                }
            }
            let members = project_member_wires(runtime, snap.members())?;
            let projection = match resolve_swarm_driver_projection(runtime, &drivers, &snap)? {
                Ok(proj) => proj,
                Err(err) => return Ok(Err(err)),
            };
            Ok(Ok((snap.run().clone(), members, projection)))
        })
        .await?;

    let (run, members, projection) = match post {
        Ok(triple) => triple,
        Err(err) => return map_swarm_error(err),
    };
    Ok(SwarmReply::Success(
        StatusCode::OK,
        SwarmDriverControlResponse {
            run: SwarmRunWire::from(&run),
            members,
            driver_status: projection.driver_status.as_str().to_owned(),
            terminal_disposition: projection
                .terminal_disposition
                .map(|d| d.as_str().to_owned()),
            terminal_summary: projection.terminal_summary,
        },
    ))
}

/// `POST /v1/workspaces/{workspace_id}/swarms/{swarm_run_id}/resume` -> `200 OK`.
#[allow(clippy::too_many_lines)]
pub(super) async fn resume_autonomous_swarm(
    State(state): State<BackendState>,
    Path((workspace_path, run_path)): Path<(String, String)>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<ResumeAutonomousSwarmRequest>,
) -> Result<SwarmReply<SwarmDriverControlResponse>, ApiError> {
    let (workspace_id, swarm_run_id) =
        authorize_run_scope(&state, principal, &workspace_path, &run_path)?;
    let _request_id = canonical_uuid(&request.request_id)?;
    validate_excluded_models_wire(&request.excluded_models)?;
    let permissions = resolve_launch_permissions(
        request.approval_mode.as_deref(),
        request.permissions.as_ref(),
    )?;
    let default_worktree = match parse_launch_worktree(&request.default_worktree_path)? {
        Ok(valid) => valid,
        Err(rejected) => return Ok(SwarmReply::DomainRejected(StatusCode::CONFLICT, rejected)),
    };
    let forge_session_id = request
        .forge_session_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    if forge_session_id.is_some() && state.coordinator_authority.is_none() {
        return Err(ApiError::Unavailable);
    }

    let hydrated = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let snap = match runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? {
                Ok(Some(snap)) => snap,
                Ok(None) => return Ok(Ok(None)),
                Err(err) => return Ok(Err(err)),
            };
            let board = match runtime.read_swarm_board_since(ReadSwarmBoardQuery {
                workspace_id,
                swarm_run_id,
                channel_id: None,
                after_sequence: None,
                limit: MAX_SWARM_BOARD_PAGE_SIZE,
            })? {
                Ok(page) => page,
                Err(err) => return Ok(Err(err)),
            };
            let prefs = runtime.resolve_execution_preferences(
                snap.members()
                    .iter()
                    .map(|member| member.identity().profile_id()),
            )?;
            let members_wire = project_member_wires(runtime, snap.members())?;
            let workspace_excluded = runtime.get_workspace_excluded_models(workspace_id)?;
            Ok(Ok(Some((
                snap,
                board,
                prefs,
                members_wire,
                workspace_excluded,
            ))))
        })
        .await?;

    let (snapshot, board_page, prefs, members_wire, workspace_excluded) = match hydrated {
        Ok(Some(data)) => data,
        Ok(None) => return Err(ApiError::NotFound),
        Err(err) => return map_swarm_error(err),
    };

    let run = snapshot.run().clone();
    if run.state() != SwarmRunState::Active {
        return map_swarm_error(SwarmError::InvalidStateTransition(
            "cannot resume non-active Swarm run",
        ));
    }

    let Some(main_channel) = snapshot
        .channels()
        .iter()
        .find(|ch| ch.name() == SWARM_MAIN_CHANNEL_NAME)
        .or_else(|| snapshot.channels().first())
        .cloned()
    else {
        return map_swarm_error(SwarmError::NotFound("swarm main channel"));
    };

    let mut all_members = Vec::new();
    let mut coordinator_record: Option<&SwarmMemberRecord> = None;
    let mut woken_by_board = BTreeSet::new();
    let mut initial_brief_posted = BTreeSet::new();

    for member in snapshot.members() {
        if member.role_kind() == SwarmRoleKind::Coordinator {
            coordinator_record = Some(member);
        }
        if matches!(
            member.member_state(),
            SwarmMemberState::Killed | SwarmMemberState::Stopped
        ) {
            continue;
        }
        if member.member_state() == SwarmMemberState::WakeQueued {
            woken_by_board.insert(member.member_id());
        }
        if member.member_state() == SwarmMemberState::WakeQueued
            || member.turns_used() > 0
            || member.committed_seen_seq() > 0
        {
            initial_brief_posted.insert(member.member_id());
        }
        let pref = prefs.get(&member.identity().profile_id());
        let provider = pref.map_or(
            CliEngine::Codex,
            heterarchy_orchestration_sessions::ExecutionPreference::cli_engine,
        );
        let model_id = pref.map_or_else(
            || "gpt-6-luna".to_owned(),
            |p| p.preferred_model().to_owned(),
        );
        let effect = pref
            .and_then(|p| p.preferred_reasoning())
            .unwrap_or("high")
            .to_owned();
        all_members.push(DriverMemberSlot {
            member_id: member.member_id(),
            roster_name: member.roster_name().to_owned(),
            role: member.role_kind(),
            profile_id: member.identity().profile_id(),
            provider,
            model_id,
            effect,
            objective: format!(
                "Resume assigned Swarm responsibilities for @{}.",
                member.roster_name()
            ),
            allow_subagents: false,
        });
    }

    let Some(coord_record) = coordinator_record else {
        return map_swarm_error(SwarmError::NotFound("swarm coordinator"));
    };
    let Some(coordinator_slot) = all_members
        .iter()
        .find(|m| m.role == SwarmRoleKind::Coordinator)
        .cloned()
    else {
        return map_swarm_error(SwarmError::NotFound("active swarm coordinator"));
    };

    let original_prompt = board_page
        .messages()
        .first()
        .map_or_else(|| run.title().to_owned(), |msg| msg.body().to_owned());
    let latest_coord_msg = board_page
        .messages()
        .iter()
        .rev()
        .find(|msg| msg.author_member_id() == Some(coordinator_slot.member_id))
        .map_or_else(|| original_prompt.clone(), |msg| msg.body().to_owned());

    let mut excluded_models: Vec<String> = run.excluded_models().iter().cloned().collect();
    for extra in request
        .excluded_models
        .iter()
        .chain(workspace_excluded.iter())
    {
        let trimmed = extra.trim();
        if !trimmed.is_empty() && !excluded_models.iter().any(|e| e == trimmed) {
            excluded_models.push(trimmed.to_owned());
        }
    }

    let (original_prompt, latest_coord_msg) = if excluded_models.is_empty() {
        (original_prompt, latest_coord_msg)
    } else {
        let available_providers = state
            .process_runner
            .current_resolver()
            .map(|resolver| detect_available_cli_providers(&resolver))
            .unwrap_or_default();
        let explicit_worker_model_id = all_members
            .iter()
            .find(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
            .map(|m| m.model_id.as_str());
        let explicit_verifier_model_id = all_members
            .iter()
            .find(|m| m.role == SwarmRoleKind::Verifier)
            .map(|m| m.model_id.as_str());
        let catalog = active_model_catalog();
        let policy_labels = resolve_active_model_policy_labels_in(
            &catalog,
            &ResolveModelPolicyLabelsParams {
                coordinator_provider: coordinator_slot.provider,
                coordinator_model_id: &coordinator_slot.model_id,
                coordinator_effect: &coordinator_slot.effect,
                explicit_worker_model_id,
                explicit_verifier_model_id,
                excluded_models: &excluded_models,
                available_providers: &available_providers,
            },
        );
        (
            sanitize_excluded_model_prescriptions_in(
                &catalog,
                &original_prompt,
                &excluded_models,
                &policy_labels,
            )
            .0,
            sanitize_excluded_model_prescriptions_in(
                &catalog,
                &latest_coord_msg,
                &excluded_models,
                &policy_labels,
            )
            .0,
        )
    };

    let coord_turns_used = coord_record.turns_used();
    let total_turns_used = usize::try_from(run.total_turns_used()).unwrap_or(0);
    let base_participant_id = coord_record.identity().participant_id();
    let base_principal = coord_record.identity().principal();
    let driver_state = state.clone();
    let run_mode = run.mode();
    let baseline_commit = run.baseline_commit_oid().clone();
    let baseline_tree = run.baseline_tree_blake3();
    let required_quorum = run.required_verifier_quorum();
    let max_members = usize::try_from(run.max_members()).unwrap_or(1);
    let max_total_turns = usize::try_from(run.max_total_turns()).unwrap_or(12);
    let main_channel_id = main_channel.channel_id();
    let main_channel_name = main_channel.name().to_owned();

    let _spawned = state
        .swarm_drivers
        .spawn_driver(swarm_run_id, move |cancellation| {
            let ctx = SwarmDriverContext {
                state: driver_state,
                principal,
                workspace_id,
                swarm_run_id,
                main_channel_id,
                main_channel_name,
                run_mode,
                baseline_commit_oid: baseline_commit,
                baseline_tree_blake3: baseline_tree,
                required_verifier_quorum: required_quorum,
                max_members,
                max_total_turns,
                original_prompt: original_prompt.clone(),
                excluded_models,
                default_worktree,
                permissions,
                forge_session_id,
                activity_id: ActivityId::from_uuid(Uuid::now_v7()),
                lease_id: Uuid::now_v7(),
                base_participant_id,
                base_principal,
                cancellation,
            };
            async move {
                if all_members.len() == 1
                    && coord_turns_used == 0
                    && woken_by_board.contains(&coordinator_slot.member_id)
                {
                    if has_dag_harness_marker(&original_prompt) {
                        return run_autonomous_dag_waves_lifecycle(ctx, coordinator_slot).await;
                    }
                    return run_autonomous_swarm_lifecycle(ctx, coordinator_slot).await;
                }
                let queued_workers: Vec<DriverMemberSlot> = all_members
                    .iter()
                    .filter(|m| {
                        matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper)
                            && woken_by_board.contains(&m.member_id)
                    })
                    .cloned()
                    .collect();
                let has_queued_verifier = all_members.iter().any(|m| {
                    m.role == SwarmRoleKind::Verifier && woken_by_board.contains(&m.member_id)
                });
                let run_peer_loop_first = !queued_workers.is_empty() || has_queued_verifier;
                let loop_state = AutonomousLoopState {
                    ctx,
                    coordinator: coordinator_slot,
                    all_members,
                    woken_by_board,
                    initial_brief_posted,
                    turns_used: total_turns_used,
                    approved_verifiers: Vec::new(),
                    verification_passed: false,
                    aborted_due_to_failure: false,
                    halted_by_inflight_member: false,
                };
                resume_autonomous_swarm_from_state(
                    loop_state,
                    queued_workers,
                    run_peer_loop_first,
                    latest_coord_msg,
                )
                .await
            }
        })?;

    let (driver_status, disposition) = state
        .swarm_drivers
        .status_and_disposition(swarm_run_id, run.state());
    let (driver_status, disposition, terminal_summary) = if driver_status == SwarmDriverStatus::Idle
    {
        let drivers = state.swarm_drivers.clone();
        let idle_proj = state
            .run_catalog(move |runtime| {
                runtime.require_operator(principal)?;
                let Some(snap) =
                    (match runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? {
                        Ok(snap) => snap,
                        Err(err) => return Ok(Err(err)),
                    })
                else {
                    return Ok(Ok(None));
                };
                match resolve_swarm_driver_projection(runtime, &drivers, &snap)? {
                    Ok(proj) => Ok(Ok(Some(proj))),
                    Err(err) => Ok(Err(err)),
                }
            })
            .await?;
        match idle_proj {
            Ok(Some(proj)) => (
                proj.driver_status,
                proj.terminal_disposition,
                proj.terminal_summary,
            ),
            Ok(None) | Err(_) => (driver_status, disposition, None),
        }
    } else {
        (driver_status, disposition, None)
    };
    Ok(SwarmReply::Success(
        StatusCode::OK,
        SwarmDriverControlResponse {
            run: SwarmRunWire::from(&run),
            members: members_wire,
            driver_status: driver_status.as_str().to_owned(),
            terminal_disposition: disposition.map(|d| d.as_str().to_owned()),
            terminal_summary,
        },
    ))
}

fn validate_slot_write_files(
    agent_slots: &[LaunchSwarmAgentSlotWire],
) -> Result<(), SwarmErrorResponse> {
    for (slot_idx, slot) in agent_slots.iter().enumerate() {
        if slot.write_files.len() > MAX_SLOT_WRITE_FILES {
            return Err(SwarmErrorResponse::permanent(
                "UNSAFE_WRITE_FILE_PATH",
                format!(
                    "agent slot {slot_idx} declares {} writeFiles entries (max {MAX_SLOT_WRITE_FILES})",
                    slot.write_files.len()
                ),
            ));
        }
        for raw_path in &slot.write_files {
            let trimmed = raw_path.trim();
            if raw_path.len() > MAX_SLOT_WRITE_FILE_PATH_BYTES
                || trimmed.len() > MAX_SLOT_WRITE_FILE_PATH_BYTES
                || raw_path.chars().any(char::is_control)
                || !is_safe_relative_repo_path(trimmed)
            {
                return Err(SwarmErrorResponse::permanent(
                    "UNSAFE_WRITE_FILE_PATH",
                    format!(
                        "agent slot {slot_idx} declares an unsafe or non-relative writeFiles path"
                    ),
                ));
            }
        }
    }
    Ok(())
}

fn validate_excluded_models_wire(excluded_models: &[String]) -> Result<(), ApiError> {
    if excluded_models.len() > MAX_EXCLUDED_MODELS
        || excluded_models
            .iter()
            .any(|model| model.trim().is_empty() || model.len() > MAX_EXCLUDED_MODEL_ID_BYTES)
    {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    Ok(())
}

fn parse_launch_worktree(
    raw: &str,
) -> Result<Result<ForgeWorktreeRef, SwarmErrorResponse>, ApiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    match ForgeWorktreeRef::new(PathBuf::from(trimmed)) {
        Ok(valid) => Ok(Ok(valid)),
        Err(SnapshotValidationError::ForbiddenSsdBuildWorktree) => {
            Ok(Err(SwarmErrorResponse::permanent(
                "FORBIDDEN_SSD_BUILD_WORKTREE",
                "Swarm worktrees under /Volumes/256.SSD/RustBuild are strictly forbidden",
            )))
        }
        Err(_) => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

fn parse_launch_slot_role(raw: &str) -> Result<SwarmRoleKind, ApiError> {
    match raw.trim() {
        "COORDINATOR" | "coordinator" => Ok(SwarmRoleKind::Coordinator),
        "WORKER" | "worker" | "LEADER_CANDIDATE" => Ok(SwarmRoleKind::Worker),
        "HELPER" | "helper" => Ok(SwarmRoleKind::Helper),
        "VERIFIER" | "verifier" => Ok(SwarmRoleKind::Verifier),
        _ => Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    }
}

fn derive_run_title(explicit_title: Option<&str>, prompt: &str) -> String {
    let raw = explicit_title
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .unwrap_or_else(|| {
            prompt
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .unwrap_or("Heterarchy Swarm Run")
        });
    let shortened: String = raw.chars().take(60).collect();
    let clamped = clamp_utf8_text(&shortened, MAX_SWARM_TITLE_BYTES);
    if clamped.trim().is_empty() {
        "Heterarchy Swarm Run".to_owned()
    } else {
        clamped
    }
}

fn default_objective_for_role(role: SwarmRoleKind, index: usize) -> String {
    match role {
        SwarmRoleKind::Coordinator => {
            "Frame the goal, identify decision criteria, and propose a conclusion.".to_owned()
        }
        SwarmRoleKind::Verifier => {
            "Test the claims and cite counterexamples or gaps in evidence.".to_owned()
        }
        SwarmRoleKind::Worker | SwarmRoleKind::Helper | SwarmRoleKind::Monitor => {
            format!("Independently investigate the goal and report evidence for angle {index}.")
        }
    }
}

fn compute_roster_verifier_quorum(roster: &[PlannedRosterSlot]) -> u32 {
    let author_count = roster
        .iter()
        .filter(|slot| matches!(slot.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .count();
    let verifier_count = roster
        .iter()
        .filter(|slot| slot.role == SwarmRoleKind::Verifier)
        .count();
    let floor = required_verifier_quorum_for_authors(author_count.max(1)).max(1);
    let quorum = if verifier_count > 0 {
        verifier_count.max(floor)
    } else {
        floor
    };
    u32::try_from(quorum).unwrap_or(1)
}

#[allow(clippy::too_many_arguments)]
fn build_autonomous_bootstrap_plan(
    catalog: &ModelCatalog,
    count_usize: usize,
    coordinator_provider: CliEngine,
    coordinator_model_id: &str,
    coordinator_effect: &str,
    agent_slots: &[LaunchSwarmAgentSlotWire],
    prompt: &str,
    prior_wave_context: Option<&str>,
    is_autonomous_dag: bool,
) -> Result<LaunchBootstrapPlan, ApiError> {
    let allow_subagents = agent_slots
        .iter()
        .find(|s| parse_launch_slot_role(&s.role).ok() == Some(SwarmRoleKind::Coordinator))
        .or_else(|| agent_slots.first())
        .is_some_and(|s| s.allow_subagents);
    let coordinator_slot = PlannedRosterSlot {
        member_id: Uuid::now_v7(),
        roster_name: "coordinator".to_owned(),
        role: SwarmRoleKind::Coordinator,
        provider: coordinator_provider,
        model_id: canonicalize_benchmark_model_id_in(
            catalog,
            coordinator_model_id,
            Some(coordinator_provider),
        ),
        effect: coordinator_effect.to_owned(),
        objective: AUTONOMOUS_COORDINATOR_OBJECTIVE.to_owned(),
        allow_subagents,
    };
    let base_prompt = if is_autonomous_dag {
        append_autonomous_dag_coordinator_brief(prompt, count_usize)
    } else {
        prompt.to_owned()
    };
    let trimmed_prior = prior_wave_context.map(str::trim).unwrap_or_default();
    let content_body = if trimmed_prior.is_empty() {
        base_prompt
    } else {
        format!("{base_prompt}\n\n[PRIOR CONTEXT]\n{trimmed_prior}")
    };
    let board_chunks = split_board_body_into_chunks(
        "@coordinator",
        &content_body,
        "\n",
        MAX_BOARD_CHUNK_BYTES,
        MAX_BOARD_MESSAGE_CHUNKS,
    )
    .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    let explicit_workers = if is_autonomous_dag {
        0
    } else {
        count_explicit_worker_slices_in_prose(prompt)
    };
    let min_settling_cap = if !is_autonomous_dag && count_usize == 2 {
        3
    } else {
        count_usize
    };
    let effective_max_members = if explicit_workers >= 1 {
        min_settling_cap
            .max(1 + explicit_workers + explicit_workers.div_ceil(4))
            .min(usize::try_from(MAX_LAUNCH_AGENTS).unwrap_or(12))
    } else {
        min_settling_cap
    };
    let max_members = u32::try_from(effective_max_members).unwrap_or(MAX_LAUNCH_AGENTS);
    let max_spawn_depth = if is_autonomous_dag { 2 } else { 4 };
    let max_total_turns = if is_autonomous_dag {
        u64::try_from((effective_max_members * 4).max(12)).unwrap_or(12)
    } else {
        u64::try_from((effective_max_members * 8).max(48)).unwrap_or(48)
    };
    Ok(LaunchBootstrapPlan {
        roster: vec![coordinator_slot],
        board_chunks,
        max_members,
        max_spawn_depth,
        max_total_turns,
        required_verifier_quorum: 1,
        is_autonomous_dag,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_launch_bootstrap_plan(
    catalog: &ModelCatalog,
    execution_style: SwarmExecutionStyle,
    count_usize: usize,
    coordinator_provider: CliEngine,
    coordinator_model_id: &str,
    coordinator_effect: &str,
    agent_slots: &[LaunchSwarmAgentSlotWire],
    pre_resolved_manual_roster: Option<Vec<PlannedRosterSlot>>,
    prompt: &str,
    start_from_wave_index: Option<u32>,
    prior_wave_context: Option<&str>,
    is_autonomous_dag: bool,
) -> Result<LaunchBootstrapPlan, ApiError> {
    if execution_style == SwarmExecutionStyle::Autonomous || is_autonomous_dag {
        return build_autonomous_bootstrap_plan(
            catalog,
            count_usize,
            coordinator_provider,
            coordinator_model_id,
            coordinator_effect,
            agent_slots,
            prompt,
            prior_wave_context,
            is_autonomous_dag,
        );
    }

    let roster = pre_resolved_manual_roster.ok_or(ApiError::Runtime(RuntimeError::InvalidInput))?;
    let mut header_lines = vec!["@all".to_owned()];
    for member in &roster {
        header_lines.push(format!("{}: {}", member.roster_name, member.objective));
    }
    header_lines.push("Return your findings as your CLI response.".to_owned());
    let wakeup_header = header_lines.join("\n");

    let mut content_body = prompt.to_owned();
    let trimmed_prior = prior_wave_context.map(str::trim).unwrap_or_default();
    if execution_style == SwarmExecutionStyle::StagedDagWaves && !trimmed_prior.is_empty() {
        let stage_num = start_from_wave_index
            .filter(|&idx| idx > 0)
            .map_or(1, |idx| idx.saturating_add(1));
        let header =
            format!("\n\n[PRIOR VERIFIED STAGE CONTEXT — RESUMING FROM STAGE {stage_num}]\n");
        let base_bytes = wakeup_header.len() + 2 + content_body.len() + header.len();
        let budget = MAX_BOARD_TOTAL_BYTES
            .saturating_sub(2_000)
            .saturating_sub(base_bytes);
        if budget > 64 {
            content_body.push_str(&header);
            content_body.push_str(&clamp_utf8_text(trimmed_prior, budget));
        }
    }

    let board_chunks = split_board_body_into_chunks(
        &wakeup_header,
        &content_body,
        "\n\n",
        MAX_BOARD_CHUNK_BYTES,
        MAX_BOARD_MESSAGE_CHUNKS,
    )
    .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;

    let max_members = u32::try_from(roster.len()).unwrap_or(MAX_LAUNCH_AGENTS);
    let max_total_turns = if execution_style == SwarmExecutionStyle::StagedDagWaves {
        u64::try_from((roster.len() * 4).max(12)).unwrap_or(12)
    } else {
        u64::try_from((roster.len() * 4).max(4)).unwrap_or(4)
    };
    let required_verifier_quorum = compute_roster_verifier_quorum(&roster);

    Ok(LaunchBootstrapPlan {
        roster,
        board_chunks,
        max_members,
        max_spawn_depth: 0,
        max_total_turns,
        required_verifier_quorum,
        is_autonomous_dag: false,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_manual_roster_slots(
    catalog: &ModelCatalog,
    count: usize,
    coordinator_provider: CliEngine,
    coordinator_model_id: &str,
    coordinator_effect: &str,
    agent_slots: &[LaunchSwarmAgentSlotWire],
    excluded_models: &[String],
    available_providers: &BTreeSet<CliEngine>,
) -> Result<Vec<PlannedRosterSlot>, ApiError> {
    if !agent_slots.is_empty() {
        if agent_slots.len() > usize::try_from(MAX_LAUNCH_AGENTS).unwrap_or(12) {
            return Err(ApiError::Runtime(RuntimeError::InvalidInput));
        }
        let mut has_coordinator = false;
        let mut worker_seq = 0usize;
        let mut helper_seq = 0usize;
        let mut verifier_seq = 0usize;
        let mut used_models = BTreeSet::new();
        let mut used_providers = BTreeSet::new();
        let mut slots = Vec::with_capacity(agent_slots.len());

        for (idx, raw) in agent_slots.iter().enumerate() {
            let parsed_role = parse_launch_slot_role(&raw.role)?;
            let role = if parsed_role == SwarmRoleKind::Coordinator && has_coordinator {
                SwarmRoleKind::Worker
            } else {
                parsed_role
            };
            if role == SwarmRoleKind::Coordinator {
                has_coordinator = true;
            }
            let roster_name = match role {
                SwarmRoleKind::Coordinator => "coordinator".to_owned(),
                SwarmRoleKind::Verifier => {
                    verifier_seq += 1;
                    format!("verifier-{verifier_seq}")
                }
                SwarmRoleKind::Helper => {
                    helper_seq += 1;
                    format!("helper-{helper_seq}")
                }
                SwarmRoleKind::Worker | SwarmRoleKind::Monitor => {
                    worker_seq += 1;
                    format!("worker-{worker_seq}")
                }
            };
            let (provider, model_id, effect) = resolve_manual_slot_model(
                catalog,
                raw,
                role,
                idx + 1,
                coordinator_provider,
                coordinator_model_id,
                coordinator_effect,
                excluded_models,
                available_providers,
                &used_models,
                &used_providers,
            )?;
            used_models.insert(model_id.clone());
            used_providers.insert(provider);
            let mut objective = raw
                .objective
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map_or_else(|| default_objective_for_role(role, idx), str::to_owned);
            if !raw.write_files.is_empty() && !objective.contains("OWNED_FILES") {
                let normalized_files: Vec<&str> = raw
                    .write_files
                    .iter()
                    .map(String::as_str)
                    .map(str::trim)
                    .collect();
                objective = format!("OWNED_FILES: {}\n{objective}", normalized_files.join(", "));
            }
            slots.push(PlannedRosterSlot {
                member_id: Uuid::now_v7(),
                roster_name,
                role,
                provider,
                model_id,
                effect,
                objective,
                allow_subagents: raw.allow_subagents,
            });
        }
        return Ok(slots);
    }

    let mut slots = Vec::with_capacity(count);
    for idx in 0..count {
        let (role, roster_name) = if idx == 0 {
            (SwarmRoleKind::Coordinator, "coordinator".to_owned())
        } else if idx + 1 == count {
            (SwarmRoleKind::Verifier, "verifier-1".to_owned())
        } else {
            (SwarmRoleKind::Worker, format!("worker-{idx}"))
        };
        slots.push(PlannedRosterSlot {
            member_id: Uuid::now_v7(),
            roster_name,
            role,
            provider: coordinator_provider,
            model_id: coordinator_model_id.to_owned(),
            effect: coordinator_effect.to_owned(),
            objective: default_objective_for_role(role, idx),
            allow_subagents: false,
        });
    }
    Ok(slots)
}

#[allow(clippy::too_many_arguments)]
fn resolve_manual_slot_model(
    catalog: &ModelCatalog,
    raw: &LaunchSwarmAgentSlotWire,
    role: SwarmRoleKind,
    ordinal: usize,
    coordinator_provider: CliEngine,
    coordinator_model_id: &str,
    coordinator_effect: &str,
    excluded_models: &[String],
    available_providers: &BTreeSet<CliEngine>,
    used_models: &BTreeSet<String>,
    used_providers: &BTreeSet<CliEngine>,
) -> Result<(CliEngine, String, String), ApiError> {
    let provider_raw = raw.provider.trim();
    let is_auto = provider_raw.eq_ignore_ascii_case("auto")
        || raw.model_id.trim().is_empty()
        || raw.model_id.trim().eq_ignore_ascii_case("auto");
    if is_auto {
        let recruited_role = match role {
            SwarmRoleKind::Verifier => RecruitedMemberRole::Verifier,
            SwarmRoleKind::Helper => RecruitedMemberRole::Helper,
            SwarmRoleKind::Coordinator | SwarmRoleKind::Worker | SwarmRoleKind::Monitor => {
                RecruitedMemberRole::Worker
            }
        };
        let picked = pick_best_allowed_model_for_role_in(
            catalog,
            &PickBestAllowedModelParams {
                role: recruited_role,
                role_ordinal: ordinal,
                used_model_ids: used_models,
                used_providers,
                excluded_models,
                available_providers,
                coordinator_model_id,
                coordinator_provider,
                coordinator_effect,
            },
        );
        return Ok((picked.provider, picked.model_id, picked.effect));
    }

    let provider = CliEngine::parse(provider_raw)
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    let migrated =
        migrate_retired_benchmark_model_id_in(catalog, raw.model_id.trim(), Some(provider));
    if migrated.is_empty() || is_retired_benchmark_model_id(&migrated) {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    if is_excluded_benchmark_model_id_in(catalog, &migrated, excluded_models) {
        let recruited_role = match role {
            SwarmRoleKind::Verifier => RecruitedMemberRole::Verifier,
            SwarmRoleKind::Helper => RecruitedMemberRole::Helper,
            SwarmRoleKind::Coordinator | SwarmRoleKind::Worker | SwarmRoleKind::Monitor => {
                RecruitedMemberRole::Worker
            }
        };
        let picked = pick_best_allowed_model_for_role_in(
            catalog,
            &PickBestAllowedModelParams {
                role: recruited_role,
                role_ordinal: ordinal,
                used_model_ids: used_models,
                used_providers,
                excluded_models,
                available_providers,
                coordinator_model_id,
                coordinator_provider,
                coordinator_effect,
            },
        );
        return Ok((picked.provider, picked.model_id, picked.effect));
    }
    let effect = if raw.effect.trim().is_empty() || raw.effect.trim().eq_ignore_ascii_case("auto") {
        find_benchmark_model_in(catalog, &migrated, Some(provider))
            .map_or(coordinator_effect, |spec| spec.default_effect.as_str())
            .to_owned()
    } else {
        raw.effect.trim().to_owned()
    };
    Ok((provider, migrated, effect))
}

#[allow(clippy::too_many_arguments)]
async fn create_standalone_run(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    request_id: Uuid,
    title: String,
    mode: SwarmRunMode,
    plan: &LaunchBootstrapPlan,
    excluded_models: BTreeSet<String>,
) -> Result<
    Result<
        (
            SwarmRunRecord,
            heterarchy_orchestration_operations::SwarmChannelRecord,
        ),
        SwarmReply<LaunchAutonomousSwarmResponse>,
    >,
    ApiError,
> {
    let baseline_commit_oid = SwarmCommitOid::new(DEFAULT_BASELINE_COMMIT_HEX)
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    let created_at_ms = current_timestamp_millis()?;
    let command = CreateSwarmRunCommand {
        request_id,
        workspace_id,
        title,
        mode,
        max_members: plan.max_members,
        max_spawn_depth: plan.max_spawn_depth,
        max_total_turns: plan.max_total_turns,
        required_verifier_quorum: plan.required_verifier_quorum,
        allow_worker_all_mention: false,
        excluded_models,
        baseline_commit_oid,
        baseline_tree_blake3: DEFAULT_BASELINE_TREE_BLAKE3,
        created_at_ms,
    };
    let publisher = state.clone();
    let ws_uuid = workspace_id.into_uuid();
    let outcome = state
        .run_operator_mutation(principal, move |runtime| {
            let run = match runtime.create_swarm_run(&command)? {
                Ok(run) => run,
                Err(err) => return Ok(Err(err)),
            };
            let main_channel = match runtime.get_swarm_channel_by_name(
                workspace_id,
                run.swarm_run_id(),
                SWARM_MAIN_CHANNEL_NAME,
            )? {
                Ok(Some(ch)) => ch,
                Ok(None) => return Ok(Err(SwarmError::NotFound("swarm main channel"))),
                Err(err) => return Ok(Err(err)),
            };
            if !run.replayed() {
                publisher.publish_state_changed(
                    RealtimeEventKind::SwarmRunChanged,
                    run.swarm_run_id(),
                    run.revision(),
                    Some(ws_uuid),
                );
            }
            Ok(Ok((run, main_channel)))
        })
        .await?;
    match outcome {
        Ok(pair) => Ok(Ok(pair)),
        Err(err) => map_swarm_error(err).map(Err),
    }
}

#[allow(clippy::too_many_lines)]
async fn create_forge_backed_run(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    spec: ForgeSwarmRunCreateSpec,
    scope: WorkspaceQueryScope,
) -> Result<
    Result<
        (
            SwarmRunRecord,
            heterarchy_orchestration_operations::SwarmChannelRecord,
        ),
        SwarmReply<LaunchAutonomousSwarmResponse>,
    >,
    ApiError,
> {
    let workspace_id = spec.workspace_id;
    let workspace_uuid = workspace_id.into_uuid();
    let session_id = spec.session_id;
    let baseline_member_id = spec.baseline_member_id;
    let mode = spec.mode;

    state
        .run_catalog(move |runtime| runtime.require_open_session(session_id, principal))
        .await?;
    state.workspace_scope_proof(scope.clone()).await?;
    state
        .runtime
        .ensure_broker_owner()
        .await
        .map_err(RuntimeError::BrokerOwner)
        .map_err(ApiError::Runtime)?;
    state
        .run_catalog(move |runtime| runtime.require_open_session(session_id, principal))
        .await?;
    state.workspace_scope_proof(scope).await?;

    let preflight_res = state
        .run_catalog({
            let spec = spec.clone();
            move |runtime| runtime.preflight_forge_swarm_run_create(&spec)
        })
        .await?;
    let preflight = match preflight_res {
        Ok(preflight) => preflight,
        Err(err) => return map_swarm_error(err).map(Err),
    };
    if let Some(replayed_run) = preflight.replay().cloned() {
        let replayed_run_id = replayed_run.swarm_run_id();
        let ch_res = state
            .run_catalog(move |runtime| {
                runtime.get_swarm_channel_by_name(
                    workspace_id,
                    replayed_run_id,
                    SWARM_MAIN_CHANNEL_NAME,
                )
            })
            .await?;
        return match ch_res {
            Ok(Some(ch)) => Ok(Ok((replayed_run, ch))),
            Ok(None) => map_swarm_error(SwarmError::NotFound("swarm main channel")).map(Err),
            Err(err) => map_swarm_error(err).map(Err),
        };
    }

    let observed_at_ms = current_timestamp_millis()?;
    let authority = state
        .coordinator_authority
        .clone()
        .ok_or(ApiError::Unavailable)?;
    let permit = Arc::clone(&state.forge_query_slots)
        .acquire_owned()
        .await
        .map_err(|_| ApiError::Unavailable)?;
    let provisioned = match authority
        .swarm_workspace_provision(
            ForgeSwarmProvisionInput {
                workspace_id: workspace_uuid,
                session_id,
                principal,
                swarm_run_id: preflight.swarm_run_id(),
                member_id: baseline_member_id,
                mode: SwarmWorkspaceMode::Inherit,
                run_mode: mode,
                candidate_commit_oid: None,
                observed_at_ms,
            },
            permit,
        )
        .await
    {
        Ok(provisioned) => provisioned,
        Err(err) => return forge_bridge::map_coordinator_bridge_error(err).map(Err),
    };

    let publisher = state.clone();
    let expected_run_id = preflight.swarm_run_id();
    let baseline_commit_oid = provisioned.baseline_commit_oid;
    let baseline_tree_blake3 = provisioned.baseline_tree_blake3;
    let outcome = state
        .run_session_mutation(session_id, principal, move |runtime| {
            let run = match runtime.create_forge_swarm_run(
                &spec,
                baseline_commit_oid,
                baseline_tree_blake3,
                observed_at_ms,
            )? {
                Ok(run) => run,
                Err(err) => return Ok(Err(err)),
            };
            if run.swarm_run_id() != expected_run_id {
                return Ok(Err(SwarmError::InvalidStateTransition(
                    "Operations run identity did not match Forge provision identity",
                )));
            }
            let main_channel = match runtime.get_swarm_channel_by_name(
                workspace_id,
                run.swarm_run_id(),
                SWARM_MAIN_CHANNEL_NAME,
            )? {
                Ok(Some(ch)) => ch,
                Ok(None) => return Ok(Err(SwarmError::NotFound("swarm main channel"))),
                Err(err) => return Ok(Err(err)),
            };
            if !run.replayed() {
                publisher.publish_state_changed(
                    RealtimeEventKind::SwarmRunChanged,
                    run.swarm_run_id(),
                    run.revision(),
                    Some(workspace_uuid),
                );
            }
            Ok(Ok((run, main_channel)))
        })
        .await?;
    match outcome {
        Ok(pair) => Ok(Ok(pair)),
        Err(err) => map_swarm_error(err).map(Err),
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn bootstrap_initial_roster_and_board(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    run: &SwarmRunRecord,
    main_channel_id: Uuid,
    main_channel_name: &str,
    base_participant_id: Uuid,
    plan: &LaunchBootstrapPlan,
) -> Result<
    Result<
        (
            Vec<DriverMemberSlot>,
            Vec<crate::wire::swarm::SwarmMemberWire>,
        ),
        SwarmError,
    >,
    ApiError,
> {
    let profile_specs: Vec<SwarmProfileSlotSpec> = plan
        .roster
        .iter()
        .map(|slot| SwarmProfileSlotSpec {
            member_id: slot.member_id,
            role_kind: slot.role,
            provider: slot.provider,
            model_id: slot.model_id.clone(),
            effect: slot.effect.clone(),
        })
        .collect();
    let now_ms = current_timestamp_millis()?;
    let publisher = state.clone();
    let resolved_profiles = state
        .run_operator_mutation(principal, move |runtime| {
            let empty_used = BTreeSet::new();
            let resolved =
                resolve_or_create_swarm_profiles(runtime, &profile_specs, &empty_used, now_ms)?;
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

    let ws_uuid = workspace_id.into_uuid();
    let swarm_run_id = run.swarm_run_id();
    let channel_name = main_channel_name.to_owned();
    let mut member_commands = Vec::with_capacity(plan.roster.len());
    let mut driver_members = Vec::with_capacity(plan.roster.len());

    let coordinator_member_id = plan
        .roster
        .iter()
        .find(|s| s.role == SwarmRoleKind::Coordinator)
        .map(|s| s.member_id);

    for slot in &plan.roster {
        let Some(resolved) = resolved_profiles.get(&slot.member_id) else {
            return Err(ApiError::Runtime(RuntimeError::InvalidInput));
        };
        let identity = build_member_identity(
            slot.role,
            resolved.profile_id,
            base_participant_id,
            principal,
        )?;
        let workspace_mode = match slot.role {
            SwarmRoleKind::Worker | SwarmRoleKind::Helper => SwarmWorkspaceMode::Share,
            SwarmRoleKind::Coordinator | SwarmRoleKind::Verifier | SwarmRoleKind::Monitor => {
                SwarmWorkspaceMode::Inherit
            }
        };
        let parent_member_id = if slot.role == SwarmRoleKind::Coordinator {
            None
        } else {
            coordinator_member_id
        };
        member_commands.push(AddSwarmMemberCommand {
            member_id: slot.member_id,
            workspace_id,
            swarm_run_id,
            roster_name: slot.roster_name.clone(),
            role_kind: slot.role,
            parent_member_id,
            workspace_mode,
            worktree_path: None,
            identity,
            initial_channels: vec![channel_name.clone()],
            added_at_ms: now_ms,
        });
        driver_members.push(DriverMemberSlot {
            member_id: slot.member_id,
            roster_name: slot.roster_name.clone(),
            role: slot.role,
            profile_id: resolved.profile_id,
            provider: resolved.provider,
            model_id: resolved.model_id.clone(),
            effect: resolved.effect.clone(),
            objective: slot.objective.clone(),
            allow_subagents: slot.allow_subagents,
        });
    }

    let board_chunks = plan.board_chunks.clone();
    let publisher = state.clone();
    let admitted_result = state
        .run_operator_mutation(principal, move |runtime| {
            let mut records = Vec::with_capacity(member_commands.len());
            for cmd in &member_commands {
                let member = match runtime.add_swarm_member(cmd)? {
                    Ok(m) => m,
                    Err(err) => return Ok(Err(err)),
                };
                publisher.publish_state_changed(
                    RealtimeEventKind::SwarmMemberStateChanged,
                    member.member_id(),
                    member.attempt_epoch().max(1),
                    Some(ws_uuid),
                );
                records.push(member);
            }
            for body in board_chunks {
                let post_cmd = PostSwarmMessageCommand {
                    message_id: Uuid::now_v7(),
                    workspace_id,
                    swarm_run_id,
                    channel_id: main_channel_id,
                    author: SwarmMessageAuthor::System,
                    body,
                    context: MessageContext::default(),
                    submitted_at_ms: now_ms,
                };
                let posted = match runtime.post_swarm_message(&post_cmd)? {
                    Ok(p) => p,
                    Err(err) => return Ok(Err(err)),
                };
                if !posted.replayed() {
                    publisher.publish_state_changed(
                        RealtimeEventKind::SwarmBoardMessagePosted,
                        posted.message().message_id(),
                        posted.message().sequence().max(1),
                        Some(ws_uuid),
                    );
                }
            }
            // Reload member records so returned wire members already show WAKE_QUEUED state!
            let refreshed = match runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? {
                Ok(Some(snap)) => project_member_wires(runtime, snap.members())?,
                Ok(None) => project_member_wires(runtime, &records)?,
                Err(err) => return Ok(Err(err)),
            };
            Ok(Ok(refreshed))
        })
        .await?;

    match admitted_result {
        Ok(member_wires) => Ok(Ok((driver_members, member_wires))),
        Err(err) => Ok(Err(err)),
    }
}

async fn abort_failed_bootstrap_run(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
) {
    if let Ok(now_ms) = current_timestamp_millis() {
        let _ = state
            .run_operator_mutation(principal, move |runtime| {
                runtime.abort_swarm_run(workspace_id, swarm_run_id, now_ms)
            })
            .await;
    }
}

async fn load_launch_replay_response(
    state: &BackendState,
    principal: AuthenticatedPrincipal,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
) -> Result<Option<LaunchAutonomousSwarmResponse>, ApiError> {
    let loaded = state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            load_launch_replay_from_runtime(runtime, workspace_id, swarm_run_id)
        })
        .await?;
    let Some((run, main_channel, members)) = loaded else {
        return Ok(None);
    };
    let (driver_status, _) = state
        .swarm_drivers
        .status_and_disposition(swarm_run_id, run.state());
    Ok(Some(LaunchAutonomousSwarmResponse {
        run: SwarmRunWire::from(&run),
        main_channel: SwarmChannelWire::from(&main_channel),
        members,
        driver_status: driver_status.as_str().to_owned(),
        replayed: true,
    }))
}

fn load_launch_replay_from_runtime(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
) -> Result<
    Option<(
        SwarmRunRecord,
        heterarchy_orchestration_operations::SwarmChannelRecord,
        Vec<crate::wire::swarm::SwarmMemberWire>,
    )>,
    RuntimeError,
> {
    let Ok(Some(snap)) = runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? else {
        return Ok(None);
    };
    let Some(main_channel) = snap
        .channels()
        .iter()
        .find(|ch| ch.name() == SWARM_MAIN_CHANNEL_NAME)
        .or_else(|| snap.channels().first())
        .cloned()
    else {
        return Ok(None);
    };
    let members = project_member_wires(runtime, snap.members())?;
    Ok(Some((snap.run().clone(), main_channel, members)))
}
