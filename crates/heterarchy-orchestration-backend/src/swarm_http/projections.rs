//! Inspection snapshot assembly, convergence quorum evaluation, and stall-policy
//! helpers for Swarm HTTP handlers.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::{
    LatestExecutionSnapshot, RecordSwarmConvergenceCommand, ReviewVerdictOutcome,
    SettleStandaloneSwarmCommand, SwarmCommitOid, SwarmConvergenceGateOutcome, SwarmError,
    SwarmMemberRecord, SwarmRoleKind, SwarmRunMode, SwarmRunRecord, SwarmRunState,
    SwarmVerdictRecord, SwarmVerificationPanelRecord, SwarmWakeupBatch,
};
use heterarchy_orchestration_runtime::{
    OrchestrationRuntime, RuntimeError, SwarmDispatchedTurnOutcome, SwarmModelSwitchOutcome,
    SwarmMonitorActionReport, SwarmStallMonitorPolicy,
};
use uuid::Uuid;

use crate::wire::autonomy_loop::ExecutionPreferenceWire;
use crate::wire::swarm::{
    DispatchSwarmTurnResponse, SwarmConvergenceTarget, SwarmMemberWire, SwarmModelSwitchResponse,
    SwarmRunInspectionResponse, SwarmStallCheckRequest, SwarmStallCheckResponse,
    SwarmWakeupBatchWire,
};
use crate::{ApiError, BackendState, current_timestamp_millis};

pub(super) struct ParsedConvergenceInput {
    pub(super) request_id: Uuid,
    pub(super) workspace_id: WorkspaceId,
    pub(super) swarm_run_id: Uuid,
    pub(super) converged_commit_oid: SwarmCommitOid,
    pub(super) converged_tree_blake3: [u8; 32],
    pub(super) converged_diff_digest: [u8; 32],
    pub(super) target: Option<SwarmConvergenceTarget>,
    pub(super) stage_candidate_only: bool,
    pub(super) observed_at_ms: i64,
}

pub(super) type ConvergenceExecutionOutcome =
    Result<(SwarmRunRecord, bool, Option<SwarmConvergenceGateOutcome>), SwarmError>;

fn resolve_latest_snapshots_for_members(
    runtime: &OrchestrationRuntime,
    members: &[SwarmMemberRecord],
) -> Result<BTreeMap<Uuid, LatestExecutionSnapshot>, RuntimeError> {
    let scopes: BTreeSet<(WorkspaceId, Uuid)> = members
        .iter()
        .filter(|member| member.active_snapshot_id().is_none() && member.attempt_epoch() > 0)
        .map(|member| (member.workspace_id(), member.swarm_run_id()))
        .collect();
    let mut resolved = BTreeMap::new();
    for (workspace_id, swarm_run_id) in scopes {
        resolved.extend(
            runtime.resolve_latest_swarm_member_snapshots_for_run_id(workspace_id, swarm_run_id)?,
        );
    }
    Ok(resolved)
}

pub(super) fn project_member_wire(
    runtime: &OrchestrationRuntime,
    member: &SwarmMemberRecord,
) -> Result<SwarmMemberWire, RuntimeError> {
    let profile_id = member.identity().profile_id();
    let preferences = runtime.resolve_execution_preferences([profile_id])?;
    let latest_snapshot = if member.active_snapshot_id().is_none() && member.attempt_epoch() > 0 {
        runtime
            .resolve_latest_swarm_member_snapshots_for_run_id(
                member.workspace_id(),
                member.swarm_run_id(),
            )?
            .get(&member.member_id())
            .copied()
    } else {
        None
    };
    Ok(SwarmMemberWire::from_record_with_projections(
        member,
        preferences.get(&profile_id),
        latest_snapshot,
    ))
}

pub(super) fn project_member_wires(
    runtime: &OrchestrationRuntime,
    members: &[SwarmMemberRecord],
) -> Result<Vec<SwarmMemberWire>, RuntimeError> {
    let preferences =
        runtime.resolve_execution_preferences(members.iter().map(|m| m.identity().profile_id()))?;
    let latest_snapshots = resolve_latest_snapshots_for_members(runtime, members)?;
    Ok(members
        .iter()
        .map(|member| {
            SwarmMemberWire::from_record_with_projections(
                member,
                preferences.get(&member.identity().profile_id()),
                latest_snapshots.get(&member.member_id()).copied(),
            )
        })
        .collect())
}

pub(super) fn project_model_switch_response(
    runtime: &OrchestrationRuntime,
    outcome: &SwarmModelSwitchOutcome,
) -> Result<SwarmModelSwitchResponse, RuntimeError> {
    let member = &outcome.member;
    let latest_snapshot = if member.active_snapshot_id().is_none() && member.attempt_epoch() > 0 {
        runtime
            .resolve_latest_swarm_member_snapshots_for_run_id(
                member.workspace_id(),
                member.swarm_run_id(),
            )?
            .get(&member.member_id())
            .copied()
    } else {
        None
    };
    Ok(SwarmModelSwitchResponse::from(outcome).with_member_latest_snapshot(latest_snapshot))
}

pub(super) fn project_wakeup_batch_wire(
    runtime: &OrchestrationRuntime,
    batch: &SwarmWakeupBatch,
) -> Result<SwarmWakeupBatchWire, RuntimeError> {
    let profile_id = batch.member().identity().profile_id();
    let preferences = runtime.resolve_execution_preferences([profile_id])?;
    Ok(SwarmWakeupBatchWire::from(batch).with_member_preference(
        preferences
            .get(&profile_id)
            .map(ExecutionPreferenceWire::from_execution_preference),
    ))
}

pub(super) fn project_stall_check_response(
    runtime: &OrchestrationRuntime,
    report: &SwarmMonitorActionReport,
) -> Result<SwarmStallCheckResponse, RuntimeError> {
    let mut response = SwarmStallCheckResponse::from(report);
    if let SwarmMonitorActionReport::LivelockBroken { outcome, .. } = report {
        response.stopped_members = project_member_wires(runtime, outcome.stopped_members())?;
    }
    Ok(response)
}

pub(super) async fn enrich_dispatch_turn_response(
    state: &BackendState,
    outcome: &SwarmDispatchedTurnOutcome,
) -> Result<DispatchSwarmTurnResponse, ApiError> {
    let wakeup_profile = outcome.wakeup_batch.member().identity().profile_id();
    let disposition_profile = outcome.disposition.member().identity().profile_id();
    let preferences = state
        .run_catalog(move |runtime| {
            runtime.resolve_execution_preferences([wakeup_profile, disposition_profile])
        })
        .await?;
    Ok(
        DispatchSwarmTurnResponse::from(outcome).with_member_preferences(
            preferences
                .get(&wakeup_profile)
                .map(ExecutionPreferenceWire::from_execution_preference),
            preferences
                .get(&disposition_profile)
                .map(ExecutionPreferenceWire::from_execution_preference),
        ),
    )
}

pub(super) fn load_full_inspection(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
) -> Result<Result<Option<SwarmRunInspectionResponse>, SwarmError>, RuntimeError> {
    let snapshot = match runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? {
        Ok(Some(snap)) => snap,
        Ok(None) => return Ok(Ok(None)),
        Err(err) => return Ok(Err(err)),
    };
    let panel = match runtime.get_swarm_verification_panel(workspace_id, swarm_run_id, None)? {
        Ok(panel) => panel,
        Err(err) => return Ok(Err(err)),
    };
    let verdicts = if let Some(active_panel) = &panel {
        match runtime.list_swarm_verdicts(workspace_id, swarm_run_id, active_panel.panel_id())? {
            Ok(items) => items,
            Err(err) => return Ok(Err(err)),
        }
    } else {
        Vec::new()
    };
    let preferences = runtime.resolve_execution_preferences(
        snapshot
            .members()
            .iter()
            .map(|member| member.identity().profile_id()),
    )?;
    let latest_snapshots = if snapshot
        .members()
        .iter()
        .any(|member| member.active_snapshot_id().is_none() && member.attempt_epoch() > 0)
    {
        runtime.resolve_latest_swarm_member_snapshots(snapshot.run())?
    } else {
        BTreeMap::new()
    };
    Ok(Ok(Some(
        SwarmRunInspectionResponse::from_parts_with_preferences_and_snapshots(
            &snapshot,
            panel.as_ref(),
            &verdicts,
            &preferences,
            &latest_snapshots,
        ),
    )))
}

pub(super) fn execute_converge_swarm(
    runtime: &OrchestrationRuntime,
    input: &ParsedConvergenceInput,
) -> Result<ConvergenceExecutionOutcome, RuntimeError> {
    let existing = match runtime.get_swarm_run(input.workspace_id, input.swarm_run_id)? {
        Ok(Some(run)) => run,
        Ok(None) => return Ok(Err(SwarmError::NotFound("swarm run"))),
        Err(err) => return Ok(Err(err)),
    };

    if input.target == Some(SwarmConvergenceTarget::Settled)
        && matches!(existing.mode(), SwarmRunMode::DagNodeHybrid { .. })
    {
        return Ok(Err(SwarmError::DagNodeHybridCannotSettleDirectly));
    }

    if existing.state() == SwarmRunState::Settled {
        return replay_settled_convergence(runtime, &existing, input);
    }

    let candidate_cmd = RecordSwarmConvergenceCommand {
        workspace_id: input.workspace_id,
        swarm_run_id: input.swarm_run_id,
        converged_commit_oid: input.converged_commit_oid.clone(),
        converged_tree_blake3: input.converged_tree_blake3,
        converged_diff_digest: input.converged_diff_digest,
        recorded_at_ms: input.observed_at_ms,
    };

    if input.stage_candidate_only {
        return match runtime.record_swarm_convergence_candidate(&candidate_cmd)? {
            Ok(run) => Ok(Ok((run, false, None))),
            Err(err) => Ok(Err(err)),
        };
    }

    let readonly_baseline =
        is_readonly_coordinator_only_baseline_convergence(runtime, &existing, input)?;

    if !readonly_baseline
        && let Err(gate_err) = precheck_convergence_quorum(
            runtime,
            input.workspace_id,
            input.swarm_run_id,
            input.converged_diff_digest,
        )?
    {
        return Ok(Err(gate_err));
    }

    let candidate_run = match runtime.record_swarm_convergence_candidate(&candidate_cmd)? {
        Ok(run) => run,
        Err(err) => return Ok(Err(err)),
    };
    let gate = if readonly_baseline {
        None
    } else {
        match runtime.verify_swarm_convergence_gate(input.workspace_id, input.swarm_run_id)? {
            Ok(gate) => Some(gate),
            Err(err) => return Ok(Err(err)),
        }
    };

    if matches!(candidate_run.mode(), SwarmRunMode::Standalone)
        && input.target != Some(SwarmConvergenceTarget::CandidateReady)
    {
        let settled_run =
            match runtime.settle_standalone_swarm_run(SettleStandaloneSwarmCommand {
                request_id: input.request_id,
                workspace_id: input.workspace_id,
                swarm_run_id: input.swarm_run_id,
                settled_at_ms: input.observed_at_ms,
            })? {
                Ok(run) => run,
                Err(err) => return Ok(Err(err)),
            };
        return Ok(Ok((settled_run, true, gate)));
    }

    Ok(Ok((candidate_run, false, gate)))
}

pub(super) fn is_readonly_coordinator_only_baseline_run(
    runtime: &OrchestrationRuntime,
    run: &SwarmRunRecord,
) -> Result<bool, RuntimeError> {
    if !matches!(run.mode(), SwarmRunMode::Standalone)
        || run.converged_commit_oid() != Some(run.baseline_commit_oid())
        || run.converged_tree_blake3() != Some(run.baseline_tree_blake3())
    {
        return Ok(false);
    }
    has_only_coordinator_or_monitor_members(runtime, run.workspace_id(), run.swarm_run_id())
}

fn is_readonly_coordinator_only_baseline_convergence(
    runtime: &OrchestrationRuntime,
    existing: &SwarmRunRecord,
    input: &ParsedConvergenceInput,
) -> Result<bool, RuntimeError> {
    if !matches!(existing.mode(), SwarmRunMode::Standalone)
        || input.converged_commit_oid != *existing.baseline_commit_oid()
        || input.converged_tree_blake3 != existing.baseline_tree_blake3()
    {
        return Ok(false);
    }
    has_only_coordinator_or_monitor_members(runtime, input.workspace_id, input.swarm_run_id)
}

fn has_only_coordinator_or_monitor_members(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
) -> Result<bool, RuntimeError> {
    let Ok(Some(snapshot)) = runtime.get_swarm_run_snapshot(workspace_id, swarm_run_id)? else {
        return Ok(false);
    };
    Ok(!snapshot.members().is_empty()
        && snapshot.members().iter().all(|member| {
            matches!(
                member.role_kind(),
                SwarmRoleKind::Coordinator | SwarmRoleKind::Monitor
            )
        }))
}

fn replay_settled_convergence(
    runtime: &OrchestrationRuntime,
    existing: &SwarmRunRecord,
    input: &ParsedConvergenceInput,
) -> Result<ConvergenceExecutionOutcome, RuntimeError> {
    if existing.converged_commit_oid() != Some(&input.converged_commit_oid)
        || existing.converged_tree_blake3() != Some(input.converged_tree_blake3)
        || existing.converged_diff_digest() != Some(input.converged_diff_digest)
    {
        return Err(RuntimeError::Conflict);
    }
    let settled = match runtime.settle_standalone_swarm_run(SettleStandaloneSwarmCommand {
        request_id: input.request_id,
        workspace_id: input.workspace_id,
        swarm_run_id: input.swarm_run_id,
        settled_at_ms: input.observed_at_ms,
    })? {
        Ok(run) => run,
        Err(err) => return Ok(Err(err)),
    };
    let gate =
        match runtime.verify_swarm_convergence_gate(input.workspace_id, input.swarm_run_id)? {
            Ok(gate) => Some(gate),
            Err(SwarmError::ReviewNotAccepted)
                if is_readonly_coordinator_only_baseline_run(runtime, &settled)? =>
            {
                None
            }
            Err(err) => return Ok(Err(err)),
        };
    Ok(Ok((settled, true, gate)))
}

fn precheck_convergence_quorum(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    target_diff_digest: [u8; 32],
) -> Result<Result<(), SwarmError>, RuntimeError> {
    let Some(panel) =
        (match runtime.get_swarm_verification_panel(workspace_id, swarm_run_id, None)? {
            Ok(panel) => panel,
            Err(err) => return Ok(Err(err)),
        })
    else {
        return Ok(Err(SwarmError::ReviewNotAccepted));
    };
    let verdicts =
        match runtime.list_swarm_verdicts(workspace_id, swarm_run_id, panel.panel_id())? {
            Ok(items) => items,
            Err(err) => return Ok(Err(err)),
        };
    Ok(evaluate_panel_verdicts_against_digest(
        &panel,
        &verdicts,
        target_diff_digest,
    ))
}

fn evaluate_panel_verdicts_against_digest(
    panel: &SwarmVerificationPanelRecord,
    verdicts: &[SwarmVerdictRecord],
    target_diff_digest: [u8; 32],
) -> Result<(), SwarmError> {
    let verifier_ids: BTreeSet<Uuid> = panel.verifier_member_ids().into_iter().collect();
    if panel.author_member_ids().is_empty() || verifier_ids.is_empty() {
        return Err(SwarmError::ReviewNotAccepted);
    }
    let mut accepted_verifiers = BTreeSet::new();
    let mut mismatched_accepted = false;

    for verdict in verdicts {
        if !verifier_ids.contains(&verdict.verifier_member_id()) {
            continue;
        }
        match verdict.outcome() {
            ReviewVerdictOutcome::Accepted => {
                if verdict.reviewed_diff_digest() == target_diff_digest {
                    accepted_verifiers.insert(verdict.verifier_member_id());
                } else {
                    mismatched_accepted = true;
                }
            }
            ReviewVerdictOutcome::Rejected | ReviewVerdictOutcome::NeedsChanges => {
                if verdict.reviewed_diff_digest() == target_diff_digest {
                    return Err(SwarmError::ReviewNotAccepted);
                }
            }
        }
    }

    let required = usize::try_from(panel.required_quorum()).unwrap_or(1);
    if accepted_verifiers.len() >= required {
        return Ok(());
    }
    if mismatched_accepted {
        return Err(SwarmError::VerdictDiffDigestMismatch);
    }
    Err(SwarmError::ReviewNotAccepted)
}

pub(super) fn build_stall_policy_and_timestamp(
    request: &SwarmStallCheckRequest,
) -> Result<(SwarmStallMonitorPolicy, i64), ApiError> {
    let defaults = SwarmStallMonitorPolicy::default();
    let policy = SwarmStallMonitorPolicy {
        stall_grace_ms: request.stall_grace_ms.unwrap_or(defaults.stall_grace_ms),
        max_stall_nudges: request
            .max_stall_nudges
            .unwrap_or(defaults.max_stall_nudges),
        max_ping_pong_streak: request
            .max_ping_pong_streak
            .unwrap_or(defaults.max_ping_pong_streak),
        max_member_turns: request
            .max_member_turns
            .unwrap_or(defaults.max_member_turns),
    };
    policy
        .validate()
        .map_err(RuntimeError::from)
        .map_err(ApiError::Runtime)?;
    let observed_at_ms = match request.observed_at_ms {
        Some(ts) if ts < 0 => return Err(ApiError::Runtime(RuntimeError::InvalidInput)),
        Some(ts) => ts,
        None => current_timestamp_millis()?,
    };
    Ok((policy, observed_at_ms))
}
