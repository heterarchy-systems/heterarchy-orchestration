//! Inspection snapshot assembly and convergence quorum evaluation helpers
//! for DAG-run HTTP handlers.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::{
    DagRunCommitOid, DagRunConvergenceGateOutcome, DagRunError, DagRunMemberRecord,
    DagRunMemberState, DagRunRecord, DagRunRoleKind, DagRunSnapshot, DagRunState,
    DagRunVerdictRecord, DagRunVerificationPanelRecord, LatestExecutionSnapshot,
    RecordDagRunConvergenceCommand, ReviewVerdictOutcome, SettleDagRunCommand,
};
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    CoordinatorSynthesisDisposition, TerminalEventRef, extract_coordinator_terminal_event_run,
    resolve_authoritative_terminal_projection,
};
use heterarchy_orchestration_runtime::{
    DagRunDispatchedTurnOutcome, DagRunModelSwitchOutcome, OrchestrationRuntime, RuntimeError,
};
use uuid::Uuid;

use crate::dag_run_driver::{DagRunAutonomousDriverRegistry, DagRunDriverStatus};
use crate::wire::autonomy_loop::ExecutionPreferenceWire;
use crate::wire::dag_run::{
    DagRunConvergenceTarget, DagRunInspectionResponse, DagRunMemberWire, DagRunModelSwitchResponse,
    DispatchDagRunTurnResponse,
};
use crate::{ApiError, BackendState};

pub(crate) struct ParsedConvergenceInput {
    pub(crate) request_id: Uuid,
    pub(crate) workspace_id: WorkspaceId,
    pub(crate) dag_run_id: Uuid,
    pub(crate) converged_commit_oid: DagRunCommitOid,
    pub(crate) converged_tree_blake3: [u8; 32],
    pub(crate) converged_diff_digest: [u8; 32],
    pub(crate) target: Option<DagRunConvergenceTarget>,
    pub(crate) stage_candidate_only: bool,
    pub(crate) observed_at_ms: i64,
}

pub(crate) type ConvergenceExecutionOutcome =
    Result<(DagRunRecord, bool, Option<DagRunConvergenceGateOutcome>), DagRunError>;

fn resolve_latest_snapshots_for_members(
    runtime: &OrchestrationRuntime,
    members: &[DagRunMemberRecord],
) -> Result<BTreeMap<Uuid, LatestExecutionSnapshot>, RuntimeError> {
    let scopes: BTreeSet<(WorkspaceId, Uuid)> = members
        .iter()
        .filter(|member| member.active_snapshot_id().is_none() && member.attempt_epoch() > 0)
        .map(|member| (member.workspace_id(), member.dag_run_id()))
        .collect();
    let mut resolved = BTreeMap::new();
    for (workspace_id, dag_run_id) in scopes {
        resolved.extend(
            runtime.resolve_latest_dag_run_member_snapshots_for_run_id(workspace_id, dag_run_id)?,
        );
    }
    Ok(resolved)
}

pub(super) fn project_member_wire(
    runtime: &OrchestrationRuntime,
    member: &DagRunMemberRecord,
) -> Result<DagRunMemberWire, RuntimeError> {
    let profile_id = member.identity().profile_id();
    let preferences = runtime.resolve_execution_preferences([profile_id])?;
    let latest_snapshot = if member.active_snapshot_id().is_none() && member.attempt_epoch() > 0 {
        runtime
            .resolve_latest_dag_run_member_snapshots_for_run_id(
                member.workspace_id(),
                member.dag_run_id(),
            )?
            .get(&member.member_id())
            .copied()
    } else {
        None
    };
    Ok(DagRunMemberWire::from_record_with_projections(
        member,
        preferences.get(&profile_id),
        latest_snapshot,
    ))
}

pub(super) fn project_member_wires(
    runtime: &OrchestrationRuntime,
    members: &[DagRunMemberRecord],
) -> Result<Vec<DagRunMemberWire>, RuntimeError> {
    let preferences =
        runtime.resolve_execution_preferences(members.iter().map(|m| m.identity().profile_id()))?;
    let latest_snapshots = resolve_latest_snapshots_for_members(runtime, members)?;
    Ok(members
        .iter()
        .map(|member| {
            DagRunMemberWire::from_record_with_projections(
                member,
                preferences.get(&member.identity().profile_id()),
                latest_snapshots.get(&member.member_id()).copied(),
            )
        })
        .collect())
}

pub(super) fn project_model_switch_response(
    runtime: &OrchestrationRuntime,
    outcome: &DagRunModelSwitchOutcome,
) -> Result<DagRunModelSwitchResponse, RuntimeError> {
    let member = &outcome.member;
    let latest_snapshot = if member.active_snapshot_id().is_none() && member.attempt_epoch() > 0 {
        runtime
            .resolve_latest_dag_run_member_snapshots_for_run_id(
                member.workspace_id(),
                member.dag_run_id(),
            )?
            .get(&member.member_id())
            .copied()
    } else {
        None
    };
    Ok(DagRunModelSwitchResponse::from(outcome).with_member_latest_snapshot(latest_snapshot))
}

pub(super) async fn enrich_dispatch_turn_response(
    state: &BackendState,
    outcome: &DagRunDispatchedTurnOutcome,
) -> Result<DispatchDagRunTurnResponse, ApiError> {
    let claimed_profile = outcome.claimed_batch.member().identity().profile_id();
    let disposition_profile = outcome.disposition.member().identity().profile_id();
    let preferences = state
        .run_catalog(move |runtime| {
            runtime.resolve_execution_preferences([claimed_profile, disposition_profile])
        })
        .await?;
    Ok(
        DispatchDagRunTurnResponse::from(outcome).with_member_preferences(
            preferences
                .get(&claimed_profile)
                .map(ExecutionPreferenceWire::from_execution_preference),
            preferences
                .get(&disposition_profile)
                .map(ExecutionPreferenceWire::from_execution_preference),
        ),
    )
}

const TERMINAL_SUMMARY_EVENTS_TAIL_LIMIT: usize = 32;

pub(super) struct ResolvedDriverProjection {
    pub(super) driver_status: DagRunDriverStatus,
    pub(super) terminal_disposition: Option<CoordinatorSynthesisDisposition>,
    pub(super) terminal_summary: Option<String>,
}

/// Resolve authoritative `(driver_status, terminal_disposition, terminal_summary)` for a DAG-run
/// snapshot. Performs a bounded tail read on `ops_dag_run_events` ONLY when the driver is `Idle`,
/// the run is neither `Aborted` nor `Converging`, and no member is `WORKING` or `WAKE_QUEUED`.
pub(super) fn resolve_dag_run_driver_projection(
    runtime: &OrchestrationRuntime,
    drivers: &DagRunAutonomousDriverRegistry,
    snapshot: &DagRunSnapshot,
) -> Result<Result<ResolvedDriverProjection, DagRunError>, RuntimeError> {
    let run = snapshot.run();
    let run_state = run.state();
    let (driver_status, explicit_disposition) =
        drivers.status_and_disposition(run.dag_run_id(), run_state);

    let has_inflight_member = snapshot.members().iter().any(|member| {
        matches!(
            member.member_state(),
            DagRunMemberState::Working | DagRunMemberState::WakeQueued
        )
    });
    if driver_status != DagRunDriverStatus::Idle
        || matches!(run_state, DagRunState::Aborted | DagRunState::Converging)
        || has_inflight_member
    {
        let fallback_disposition = explicit_disposition.or_else(|| {
            (driver_status == DagRunDriverStatus::Idle && run_state == DagRunState::Settled)
                .then_some(CoordinatorSynthesisDisposition::Delivered)
        });
        return Ok(Ok(ResolvedDriverProjection {
            driver_status,
            terminal_disposition: fallback_disposition,
            terminal_summary: None,
        }));
    }

    let recent_events = match runtime.read_recent_dag_run_events(
        run.workspace_id(),
        run.dag_run_id(),
        TERMINAL_SUMMARY_EVENTS_TAIL_LIMIT,
    )? {
        Ok(events) => events,
        Err(err) => return Ok(Err(err)),
    };

    let coordinator_member_ids: BTreeSet<Uuid> = snapshot
        .members()
        .iter()
        .filter(|member| {
            member.role_kind() == DagRunRoleKind::Coordinator
                || member.roster_name().eq_ignore_ascii_case("coordinator")
        })
        .map(DagRunMemberRecord::member_id)
        .collect();
    let event_refs: Vec<TerminalEventRef<'_>> = recent_events
        .iter()
        .map(|ev| TerminalEventRef {
            sequence: ev.seq(),
            author_member_id: ev.author_member_id(),
            author_display_name: ev.author_name(),
            body: ev.body(),
        })
        .collect();
    let extraction = extract_coordinator_terminal_event_run(&event_refs, &coordinator_member_ids);
    let all_members_zero_turns = snapshot
        .members()
        .iter()
        .all(|member| member.turns_used() == 0);
    let (terminal_disposition, terminal_summary) = resolve_authoritative_terminal_projection(
        run_state,
        all_members_zero_turns,
        explicit_disposition,
        extraction,
    );

    Ok(Ok(ResolvedDriverProjection {
        driver_status,
        terminal_disposition,
        terminal_summary,
    }))
}

pub(super) fn load_full_inspection(
    runtime: &OrchestrationRuntime,
    drivers: &DagRunAutonomousDriverRegistry,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Result<Option<DagRunInspectionResponse>, DagRunError>, RuntimeError> {
    let snapshot = match runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? {
        Ok(Some(snap)) => snap,
        Ok(None) => return Ok(Ok(None)),
        Err(err) => return Ok(Err(err)),
    };
    let panel = match runtime.get_dag_run_verification_panel(workspace_id, dag_run_id, None)? {
        Ok(panel) => panel,
        Err(err) => return Ok(Err(err)),
    };
    let verdicts = if let Some(active_panel) = &panel {
        match runtime.list_dag_run_verdicts(workspace_id, dag_run_id, active_panel.panel_id())? {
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
        runtime.resolve_latest_dag_run_member_snapshots(snapshot.run())?
    } else {
        BTreeMap::new()
    };
    let projection = match resolve_dag_run_driver_projection(runtime, drivers, &snapshot)? {
        Ok(proj) => proj,
        Err(err) => return Ok(Err(err)),
    };
    let acceptance_ledger = match runtime.get_dag_run_acceptance_ledger(workspace_id, dag_run_id)? {
        Ok(ledger) => ledger,
        Err(err) => return Ok(Err(err)),
    };
    let mut response = DagRunInspectionResponse::from_parts_with_preferences_and_snapshots(
        &snapshot,
        panel.as_ref(),
        &verdicts,
        &preferences,
        &latest_snapshots,
    )
    .with_driver_state(
        Some(projection.driver_status.as_str().to_owned()),
        projection
            .terminal_disposition
            .map(|d| d.as_str().to_owned()),
        projection.terminal_summary,
    )
    .with_acceptance_criteria(&acceptance_ledger);
    let team = runtime.get_dag_run_team_ref(workspace_id, dag_run_id)?;
    response.run = drivers.project_run_wire_with_team(snapshot.run(), team);
    Ok(Ok(Some(response)))
}

pub(crate) fn execute_converge_dag_run(
    runtime: &OrchestrationRuntime,
    input: &ParsedConvergenceInput,
) -> Result<ConvergenceExecutionOutcome, RuntimeError> {
    let existing = match runtime.get_dag_run(input.workspace_id, input.dag_run_id)? {
        Ok(Some(run)) => run,
        Ok(None) => return Ok(Err(DagRunError::NotFound("dag_run"))),
        Err(err) => return Ok(Err(err)),
    };

    if existing.state() == DagRunState::Settled {
        return replay_settled_convergence(runtime, &existing, input);
    }

    let candidate_cmd = RecordDagRunConvergenceCommand {
        workspace_id: input.workspace_id,
        dag_run_id: input.dag_run_id,
        converged_commit_oid: input.converged_commit_oid.clone(),
        converged_tree_blake3: input.converged_tree_blake3,
        converged_diff_digest: input.converged_diff_digest,
        recorded_at_ms: input.observed_at_ms,
    };

    if input.stage_candidate_only {
        return match runtime.record_dag_run_convergence_candidate(&candidate_cmd)? {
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
            input.dag_run_id,
            input.converged_diff_digest,
        )?
    {
        return Ok(Err(gate_err));
    }

    // Settling also requires every acceptance criterion to be MET; refuse before the
    // candidate-ready transition so a refusal leaves the run state untouched.
    if input.target != Some(DagRunConvergenceTarget::CandidateReady)
        && let Err(acceptance_err) =
            runtime.verify_dag_run_acceptance_criteria_met(input.workspace_id, input.dag_run_id)?
    {
        return Ok(Err(acceptance_err));
    }

    let candidate_run = match runtime.record_dag_run_convergence_candidate(&candidate_cmd)? {
        Ok(run) => run,
        Err(err) => return Ok(Err(err)),
    };
    let gate = if readonly_baseline {
        None
    } else {
        match runtime.verify_dag_run_convergence_gate(input.workspace_id, input.dag_run_id)? {
            Ok(gate) => Some(gate),
            Err(err) => return Ok(Err(err)),
        }
    };

    if input.target != Some(DagRunConvergenceTarget::CandidateReady) {
        let settled_run = match runtime.settle_dag_run(SettleDagRunCommand {
            request_id: input.request_id,
            workspace_id: input.workspace_id,
            dag_run_id: input.dag_run_id,
            settled_at_ms: input.observed_at_ms,
        })? {
            Ok(run) => run,
            Err(err) => return Ok(Err(err)),
        };
        let _ = runtime.award_dag_run_settlement_work_credits(
            input.workspace_id,
            input.dag_run_id,
            input.observed_at_ms,
        );
        return Ok(Ok((settled_run, true, gate)));
    }

    Ok(Ok((candidate_run, false, gate)))
}

pub(super) fn is_readonly_coordinator_only_baseline_run(
    runtime: &OrchestrationRuntime,
    run: &DagRunRecord,
) -> Result<bool, RuntimeError> {
    if run.converged_commit_oid() != Some(run.baseline_commit_oid())
        || run.converged_tree_blake3() != Some(run.baseline_tree_blake3())
    {
        return Ok(false);
    }
    has_only_coordinator_or_monitor_members(runtime, run.workspace_id(), run.dag_run_id())
}

fn is_readonly_coordinator_only_baseline_convergence(
    runtime: &OrchestrationRuntime,
    existing: &DagRunRecord,
    input: &ParsedConvergenceInput,
) -> Result<bool, RuntimeError> {
    if input.converged_commit_oid != *existing.baseline_commit_oid()
        || input.converged_tree_blake3 != existing.baseline_tree_blake3()
    {
        return Ok(false);
    }
    has_only_coordinator_or_monitor_members(runtime, input.workspace_id, input.dag_run_id)
}

fn has_only_coordinator_or_monitor_members(
    runtime: &OrchestrationRuntime,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<bool, RuntimeError> {
    let Ok(Some(snapshot)) = runtime.get_dag_run_snapshot(workspace_id, dag_run_id)? else {
        return Ok(false);
    };
    Ok(!snapshot.members().is_empty()
        && snapshot.members().iter().all(|member| {
            matches!(
                member.role_kind(),
                DagRunRoleKind::Coordinator | DagRunRoleKind::Monitor
            )
        }))
}

fn replay_settled_convergence(
    runtime: &OrchestrationRuntime,
    existing: &DagRunRecord,
    input: &ParsedConvergenceInput,
) -> Result<ConvergenceExecutionOutcome, RuntimeError> {
    if existing.converged_commit_oid() != Some(&input.converged_commit_oid)
        || existing.converged_tree_blake3() != Some(input.converged_tree_blake3)
        || existing.converged_diff_digest() != Some(input.converged_diff_digest)
    {
        return Err(RuntimeError::Conflict);
    }
    let settled = match runtime.settle_dag_run(SettleDagRunCommand {
        request_id: input.request_id,
        workspace_id: input.workspace_id,
        dag_run_id: input.dag_run_id,
        settled_at_ms: input.observed_at_ms,
    })? {
        Ok(run) => run,
        Err(err) => return Ok(Err(err)),
    };
    let gate =
        match runtime.verify_dag_run_convergence_gate(input.workspace_id, input.dag_run_id)? {
            Ok(gate) => Some(gate),
            Err(DagRunError::ReviewNotAccepted)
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
    dag_run_id: Uuid,
    target_diff_digest: [u8; 32],
) -> Result<Result<(), DagRunError>, RuntimeError> {
    let Some(panel) =
        (match runtime.get_dag_run_verification_panel(workspace_id, dag_run_id, None)? {
            Ok(panel) => panel,
            Err(err) => return Ok(Err(err)),
        })
    else {
        return Ok(Err(DagRunError::ReviewNotAccepted));
    };
    let verdicts =
        match runtime.list_dag_run_verdicts(workspace_id, dag_run_id, panel.panel_id())? {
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
    panel: &DagRunVerificationPanelRecord,
    verdicts: &[DagRunVerdictRecord],
    target_diff_digest: [u8; 32],
) -> Result<(), DagRunError> {
    let verifier_ids: BTreeSet<Uuid> = panel.verifier_member_ids().into_iter().collect();
    if panel.author_member_ids().is_empty() || verifier_ids.is_empty() {
        return Err(DagRunError::ReviewNotAccepted);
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
                    return Err(DagRunError::ReviewNotAccepted);
                }
            }
        }
    }

    let required = usize::try_from(panel.required_quorum()).unwrap_or(1);
    if accepted_verifiers.len() >= required {
        return Ok(());
    }
    if mismatched_accepted {
        return Err(DagRunError::VerdictDiffDigestMismatch);
    }
    Err(DagRunError::ReviewNotAccepted)
}
