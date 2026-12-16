//! `ExecutionPlanKind::Graph` background driver powered by `heterarchy-dag-engine`.
//!
//! Replaces the legacy `staged_waves.rs` execution loop with:
//! 1. Deterministic [`DagPlan`] wave scheduling and disjoint write-set conflict serialization.
//! 2. Workspace-serialized [`verify_wave_with_fallback`] (optimistic combined batch + sequential
//!    cumulative fallback bounded strictly by `P_max <= 2W`).
//! 3. [`DagRunLifecycleController`] + [`QuiescenceTracker`] (`15s` full quiescence barrier)
//!    for `REPLAN_REQUESTED` / fail-closed `HUMAN_REVIEW` transitions.
//! 4. Two-step idempotent [`execute_handoff_intent`] commit tracking.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex};

use heterarchy_contracts::{OrchestrationRunStatus, RuntimePolicy};
use heterarchy_dag_engine::{
    BatchPassVerdict, BatchVerificationPort, ConvergenceLoopController, ConvergenceRoundTransition,
    DagNodeSpec, DagPlan, DagPlanError, DagRunLifecycleController, HandoffCommitPort,
    HandoffCommitReply, HandoffIntentKey, HandoffIntentRecord, HumanReviewReason,
    InMemoryHandoffIntentJournal, NodeAttemptDecision, NodeCandidate, ReplanTransitionOutcome,
    ReviewerVerdictKind, VerificationFailure, VerifierOutcomeKind, WriteConflictPolicy,
    execute_handoff_intent, verify_wave_with_fallback,
};
use heterarchy_execution_substrate::QuiescenceTracker;
use heterarchy_orchestration_operations::{DagRunCommitOid, DagRunRoleKind};
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    CoordinatorSynthesisDisposition, MISSING_DAG_RECRUIT_FOLLOWUP, PlanAutonomousRecruitmentParams,
    active_model_catalog, classify_verifier_assessment, contains_no_recruitment_needed,
    extract_coordinator_acceptance_directives, plan_autonomous_recruitment_in,
};
use heterarchy_orchestration_runtime::dag_run_dispatcher::TurnHandoffDispatchHint;
use thiserror::Error;
use tokio::task::JoinSet;
use uuid::Uuid;

use super::context::{
    ApprovedVerifierInput, DagRunDriverContext, DriverMemberSlot, DriverTurnOutcome,
};

mod acceptance;
mod convergence;
pub(crate) mod team_roundtable;

pub(crate) use acceptance::BASELINE_EVENT_HEADER;
use acceptance::{
    AcceptanceRoster, HandoffInputs, apply_coordinator_directives, capture_acceptance_baseline,
    finish_with_acceptance_gate,
};
use convergence::{
    build_round_completion_envelope, compute_round_tree_and_diff_hex, run_reviewer_fast_fail_gate,
};
use team_roundtable::{
    IntraTeamRoundTablePolicy, RoundTableLoopOutcome, TeamRoundTableContext,
    post_team_coordinator_kickoff_if_needed, resolve_team_roundtable_context,
    run_intra_team_roundtable_loop, run_stage3_team_convergence_synthesis_if_needed,
};

#[derive(Debug, Error)]
#[error("driver verification port failed: {0}")]
pub(crate) struct DriverPortError(pub(crate) String);

/// Two-step idempotent [`HandoffCommitPort`] committing a verified candidate into
/// durable Orchestration DAG-run state (`SETTLED` / `CANDIDATE_READY`).
pub(crate) struct DriverHandoffCommitPort {
    pub(crate) ctx: DagRunDriverContext,
    pub(crate) has_authors: bool,
    pub(crate) approved_verifiers: Vec<ApprovedVerifierInput>,
    pub(crate) commit_oid: DagRunCommitOid,
    pub(crate) verified_tree_blake3: [u8; 32],
}

impl HandoffCommitPort for DriverHandoffCommitPort {
    type Error = DriverPortError;

    fn read_committed_by_intent(
        &self,
        intent_id: Uuid,
    ) -> impl Future<Output = Result<Option<String>, Self::Error>> + Send {
        let ctx = self.ctx.clone();
        async move { Ok(ctx.read_committed_handoff_oid(intent_id).await) }
    }

    fn commit_candidate(
        &self,
        intent: &HandoffIntentRecord,
    ) -> impl Future<Output = Result<HandoffCommitReply, Self::Error>> + Send {
        let ctx = self.ctx.clone();
        let has_authors = self.has_authors;
        let approved = self.approved_verifiers.clone();
        let commit_oid = self.commit_oid.clone();
        let verified_tree = self.verified_tree_blake3;
        let intent_id = intent.intent_id;
        async move {
            match ctx
                .commit_verified_handoff(
                    intent_id,
                    has_authors,
                    &approved,
                    &commit_oid,
                    verified_tree,
                )
                .await
            {
                Ok(forge_commit_oid) => Ok(HandoffCommitReply::Committed { forge_commit_oid }),
                Err(reason) => Ok(HandoffCommitReply::Rejected {
                    reason: reason.to_owned(),
                }),
            }
        }
    }
}

#[derive(Debug, Default)]
struct WaveVerifierState {
    optimistic_evaluated: bool,
    approved_verifiers: Vec<ApprovedVerifierInput>,
    defective_roster_names: BTreeSet<String>,
    failure_summary: String,
    verified_tree_blake3: [u8; 32],
    verifier_outputs: Vec<String>,
}

struct DriverWaveVerificationPort {
    ctx: DagRunDriverContext,
    quiescence: QuiescenceTracker,
    verifiers: Vec<DriverMemberSlot>,
    authors_by_node_id: BTreeMap<Uuid, DriverMemberSlot>,
    all_author_names: Vec<String>,
    round_ordinal: u32,
    candidate_tree_hint: Option<String>,
    state: Arc<Mutex<WaveVerifierState>>,
}

impl DriverWaveVerificationPort {
    fn new(
        ctx: DagRunDriverContext,
        quiescence: QuiescenceTracker,
        verifiers: Vec<DriverMemberSlot>,
        authors: &[DriverMemberSlot],
        baseline_tree_blake3: [u8; 32],
    ) -> Self {
        let authors_by_node_id = authors
            .iter()
            .map(|slot| (slot.member_id, slot.clone()))
            .collect();
        let all_author_names = authors
            .iter()
            .map(|slot| slot.roster_name.clone())
            .collect();
        Self {
            ctx,
            quiescence,
            verifiers,
            authors_by_node_id,
            all_author_names,
            round_ordinal: 1,
            candidate_tree_hint: None,
            state: Arc::new(Mutex::new(WaveVerifierState {
                verified_tree_blake3: baseline_tree_blake3,
                ..WaveVerifierState::default()
            })),
        }
    }

    fn with_convergence_context(
        mut self,
        round_ordinal: u32,
        candidate_tree_hint: Option<String>,
    ) -> Self {
        self.round_ordinal = round_ordinal.max(1);
        self.candidate_tree_hint = candidate_tree_hint;
        self
    }

    fn approved_verifiers(&self) -> Vec<ApprovedVerifierInput> {
        self.state
            .lock()
            .map(|guard| guard.approved_verifiers.clone())
            .unwrap_or_default()
    }

    fn verifier_outputs(&self) -> Vec<String> {
        self.state
            .lock()
            .map(|guard| guard.verifier_outputs.clone())
            .unwrap_or_default()
    }
}

impl BatchVerificationPort for DriverWaveVerificationPort {
    type Error = DriverPortError;

    fn rollback_to_baseline(&self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        std::future::ready(Ok(()))
    }

    fn rollback_to_prefix(
        &self,
        _accepted_prefix: &[NodeCandidate],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        std::future::ready(Ok(()))
    }

    fn apply_and_verify(
        &self,
        candidates: &[NodeCandidate],
    ) -> impl Future<Output = Result<BatchPassVerdict, Self::Error>> + Send {
        let ctx = self.ctx.clone();
        let quiescence = self.quiescence.clone();
        let verifiers = self.verifiers.clone();
        let authors_by_node_id = self.authors_by_node_id.clone();
        let all_author_names = self.all_author_names.clone();
        let round_ordinal = self.round_ordinal;
        let candidate_tree_hint = self.candidate_tree_hint.clone();
        let state = Arc::clone(&self.state);
        let candidates_owned = candidates.to_vec();

        async move {
            if ctx.is_cancelled() {
                return Err(DriverPortError(
                    "run cancelled during wave verification".to_owned(),
                ));
            }
            let already_evaluated = state
                .lock()
                .map_err(|_| DriverPortError("wave verifier state lock poisoned".to_owned()))?
                .optimistic_evaluated;

            if !already_evaluated {
                return evaluate_optimistic_wave_verifiers(
                    &ctx,
                    &quiescence,
                    verifiers,
                    &authors_by_node_id,
                    &all_author_names,
                    &candidates_owned,
                    round_ordinal,
                    candidate_tree_hint.as_deref(),
                    &state,
                )
                .await;
            }

            // Sequential cumulative fallback isolation: inspect the cumulative slice so healthy
            // sibling candidates are preserved while defective candidates are isolated for retry.
            let (defective_names, failure_summary, verified_tree) = {
                let guard = state
                    .lock()
                    .map_err(|_| DriverPortError("wave verifier state lock poisoned".to_owned()))?;
                (
                    guard.defective_roster_names.clone(),
                    guard.failure_summary.clone(),
                    guard.verified_tree_blake3,
                )
            };

            let any_defective = candidates_owned.iter().any(|candidate| {
                authors_by_node_id
                    .get(&candidate.node_id)
                    .is_some_and(|slot| defective_names.contains(&slot.roster_name))
            });
            if any_defective {
                Ok(BatchPassVerdict::Failed(VerificationFailure {
                    summary: failure_summary,
                    exit_code: Some(1),
                }))
            } else {
                Ok(BatchPassVerdict::Passed {
                    verified_tree_blake3: verified_tree,
                })
            }
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn evaluate_optimistic_wave_verifiers(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    verifiers: Vec<DriverMemberSlot>,
    authors_by_node_id: &BTreeMap<Uuid, DriverMemberSlot>,
    all_author_names: &[String],
    candidates_owned: &[NodeCandidate],
    round_ordinal: u32,
    candidate_tree_hint: Option<&str>,
    state: &Arc<Mutex<WaveVerifierState>>,
) -> Result<BatchPassVerdict, DriverPortError> {
    let mut approved = Vec::new();
    let mut defective_names = BTreeSet::new();
    let mut defect_summaries = Vec::new();
    let mut verifier_outputs = Vec::new();

    if !verifiers.is_empty() {
        let mut join_set = JoinSet::new();
        for verifier in verifiers {
            let ctx = ctx.clone();
            let quiescence = quiescence.clone();
            let tree_hint = candidate_tree_hint.map(str::to_owned);
            join_set.spawn(async move {
                let _guard = quiescence.track_in_flight_turn();
                ctx.set_next_turn_handoff_hint(
                    verifier.member_id,
                    TurnHandoffDispatchHint {
                        round_ordinal,
                        attempt_ordinal: 1,
                        write_files: Vec::new(),
                        rejection_feedback: Vec::new(),
                    },
                );
                let has_charter =
                    crate::dag_run_http::persona_charter::has_persona_charter(&verifier.objective);
                if let Some(hex) = tree_hint.as_deref() {
                    let header = format!("@{}", verifier.roster_name);
                    let body = if has_charter {
                        format!(
                            "{}\n\nVerify round {round_ordinal} wave candidates against acceptance criteria.\nCandidate Tree BLAKE3: {hex}",
                            verifier.objective
                        )
                    } else {
                        format!(
                            "Verify round {round_ordinal} wave candidates against acceptance criteria.\nCandidate Tree BLAKE3: {hex}"
                        )
                    };
                    let _ = ctx
                        .post_event_chunks(None, &header, &body, "\n", None)
                        .await;
                } else if has_charter && round_ordinal == 1 {
                    let header = format!("@{}", verifier.roster_name);
                    let body = format!(
                        "{}\n\nVerify completed wave candidates against acceptance criteria.",
                        verifier.objective
                    );
                    let _ = ctx
                        .post_event_chunks(None, &header, &body, "\n", None)
                        .await;
                } else if !ctx.is_member_wake_queued(verifier.member_id).await {
                    let header = format!("@{}", verifier.roster_name);
                    let _ = ctx
                        .post_event_chunks(
                            None,
                            &header,
                            "Verify completed wave candidates against acceptance criteria.",
                            "\n",
                            None,
                        )
                        .await;
                }
                let turn = ctx.dispatch_member_turn(&verifier).await;
                (verifier, turn)
            });
        }
        let mut completed_verifiers = 0usize;
        while let Some(joined) = join_set.join_next().await {
            let Ok((verifier, turn)) = joined else {
                continue;
            };
            if turn.outcome != DriverTurnOutcome::Done {
                defect_summaries.push(format!(
                    "verifier @{} turn failed ({:?})",
                    verifier.roster_name, turn.outcome
                ));
                continue;
            }
            completed_verifiers += 1;
            verifier_outputs.push(turn.clean_output.clone());
            let assessment = classify_verifier_assessment(
                &turn.clean_output,
                all_author_names,
                &verifier.roster_name,
            );
            if assessment.passed && assessment.fix_targets.is_empty() {
                approved.push(ApprovedVerifierInput {
                    member_id: verifier.member_id,
                    roster_name: verifier.roster_name,
                    rationale: assessment.rationale,
                });
            } else {
                for target in assessment.fix_targets {
                    defective_names.insert(target);
                }
                if !assessment.rationale.trim().is_empty() {
                    defect_summaries.push(assessment.rationale);
                }
            }
        }
        let required = usize::try_from(ctx.required_verifier_quorum.max(1)).unwrap_or(1);
        if (completed_verifiers == 0 || approved.len() < required) && defective_names.is_empty() {
            for candidate in candidates_owned {
                if let Some(slot) = authors_by_node_id.get(&candidate.node_id) {
                    defective_names.insert(slot.roster_name.clone());
                }
            }
        }
    }

    let verified_tree = match ctx.capture_converged_anchor().await {
        Some((_, tree)) => tree,
        None => compute_candidates_tree_digest(candidates_owned),
    };
    let summary = if defect_summaries.is_empty() {
        "wave verification rejected one or more candidates".to_owned()
    } else {
        defect_summaries.join("; ")
    };

    let passed = defective_names.is_empty();
    {
        let mut guard = state
            .lock()
            .map_err(|_| DriverPortError("wave verifier state lock poisoned".to_owned()))?;
        guard.optimistic_evaluated = true;
        guard.approved_verifiers = approved;
        guard.defective_roster_names = defective_names;
        guard.failure_summary.clone_from(&summary);
        guard.verified_tree_blake3 = verified_tree;
        guard.verifier_outputs = verifier_outputs;
    }

    if passed {
        Ok(BatchPassVerdict::Passed {
            verified_tree_blake3: verified_tree,
        })
    } else {
        Ok(BatchPassVerdict::Failed(VerificationFailure {
            summary,
            exit_code: Some(1),
        }))
    }
}

/// Build a validated [`DagPlan`] from driver member slots using `heterarchy-dag-engine`.
///
/// Coordinator slots occupy Wave 0; Worker/Helper slots depend on Coordinator slots and carry
/// normalized declared `write_paths`, with overlapping concurrent writes deterministically
/// serialized into pairwise write-disjoint sub-batches.
///
/// # Errors
/// Propagates [`DagPlanError`] when declared `write_paths` contain reserved roots or invalid paths.
pub(crate) fn build_dag_plan_for_members(
    members: &[DriverMemberSlot],
    include_coordinators: bool,
) -> Result<Option<DagPlan>, DagPlanError> {
    let coordinator_ids: Vec<Uuid> = if include_coordinators {
        members
            .iter()
            .filter(|slot| slot.role == DagRunRoleKind::Coordinator)
            .map(|slot| slot.member_id)
            .collect()
    } else {
        Vec::new()
    };
    let researcher_ids: Vec<Uuid> = members
        .iter()
        .filter(|slot| slot.role == DagRunRoleKind::Researcher)
        .map(|slot| slot.member_id)
        .collect();
    let author_ids: Vec<Uuid> = members
        .iter()
        .filter(|slot| matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper))
        .map(|slot| slot.member_id)
        .collect();
    let reviewer_ids: Vec<Uuid> = members
        .iter()
        .filter(|slot| slot.role == DagRunRoleKind::Reviewer)
        .map(|slot| slot.member_id)
        .collect();

    let mut worker_deps = coordinator_ids.clone();
    worker_deps.extend(researcher_ids.iter().copied());

    let reviewer_deps: Vec<Uuid> = if author_ids.is_empty() {
        worker_deps.clone()
    } else {
        author_ids.clone()
    };

    let synthesizer_deps: Vec<Uuid> = if !reviewer_ids.is_empty() {
        reviewer_ids.clone()
    } else if !author_ids.is_empty() {
        author_ids.clone()
    } else {
        worker_deps.clone()
    };

    let mut specs = Vec::new();
    for slot in members {
        match slot.role {
            DagRunRoleKind::Coordinator if include_coordinators => {
                specs.push(DagNodeSpec {
                    node_id: slot.member_id,
                    label: slot.roster_name.clone(),
                    dependencies: Vec::new(),
                    write_paths: Vec::new(),
                    max_attempts: None,
                });
            }
            DagRunRoleKind::Researcher => {
                specs.push(DagNodeSpec {
                    node_id: slot.member_id,
                    label: slot.roster_name.clone(),
                    dependencies: coordinator_ids.clone(),
                    write_paths: Vec::new(),
                    max_attempts: None,
                });
            }
            DagRunRoleKind::Worker | DagRunRoleKind::Helper => {
                specs.push(DagNodeSpec {
                    node_id: slot.member_id,
                    label: slot.roster_name.clone(),
                    dependencies: worker_deps.clone(),
                    write_paths: slot.write_files.clone(),
                    max_attempts: None,
                });
            }
            DagRunRoleKind::Reviewer => {
                specs.push(DagNodeSpec {
                    node_id: slot.member_id,
                    label: slot.roster_name.clone(),
                    dependencies: reviewer_deps.clone(),
                    write_paths: Vec::new(),
                    max_attempts: None,
                });
            }
            DagRunRoleKind::Synthesizer => {
                specs.push(DagNodeSpec {
                    node_id: slot.member_id,
                    label: slot.roster_name.clone(),
                    dependencies: synthesizer_deps.clone(),
                    write_paths: Vec::new(),
                    max_attempts: None,
                });
            }
            DagRunRoleKind::Coordinator | DagRunRoleKind::Verifier | DagRunRoleKind::Monitor => {}
        }
    }
    if specs.is_empty() {
        return Ok(None);
    }
    DagPlan::try_new(specs, WriteConflictPolicy::SerializeSubBatches).map(Some)
}

/// Drive an Autonomous `ExecutionPlanKind::Graph` run:
/// Coordinator Turn 1 -> recruit specialists -> `heterarchy-dag-engine` [`DagPlan`] waves ->
/// [`verify_wave_with_fallback`] + [`DagRunLifecycleController`] quiescence/replan barrier ->
/// two-step idempotent [`execute_handoff_intent`] settlement.
pub(crate) async fn run_autonomous_graph_lifecycle(
    ctx: DagRunDriverContext,
    coordinator: DriverMemberSlot,
) -> Option<CoordinatorSynthesisDisposition> {
    let Ok(mut lifecycle) = DagRunLifecycleController::new(runtime_policy_for_context(&ctx)) else {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    };

    let turn1 = {
        let _turn_guard = lifecycle.quiescence().track_in_flight_turn();
        ctx.dispatch_member_turn(&coordinator).await
    };
    if turn1.outcome != DriverTurnOutcome::Done || ctx.is_cancelled() {
        return None;
    }

    let (plan, plan_source) = plan_dag_recruitment_with_followup(
        &ctx,
        &coordinator,
        &turn1.clean_output,
        lifecycle.quiescence(),
    )
    .await?;
    let directives = extract_coordinator_acceptance_directives(&plan_source);
    if let Some(stopped) = apply_coordinator_directives(&ctx, &directives).await {
        return Some(stopped);
    }
    let capture_baseline = ctx
        .capture_baseline
        .or(directives.baseline)
        .unwrap_or(false);

    if plan.members.is_empty() {
        if !plan.clean_summary.is_empty() && !ctx.is_cancelled() {
            let _ = ctx
                .post_event_chunks(
                    Some(coordinator.member_id),
                    "[done]",
                    &plan.clean_summary,
                    "\n",
                    None,
                )
                .await;
        }
        if ctx.is_cancelled() {
            return None;
        }
        let members_by_id = BTreeMap::new();
        let roster = AcceptanceRoster::new(&[], &members_by_id, &[], "", false);
        return finish_with_acceptance_gate(
            &ctx,
            &mut lifecycle,
            &roster,
            HandoffInputs {
                has_authors: false,
                approved_verifiers: Vec::new(),
                dag_revision: 1,
                baseline: None,
            },
        )
        .await;
    }

    let mut all_members = vec![coordinator.clone()];
    let Ok(admitted) = ctx
        .admit_recruited_specs(coordinator.member_id, &plan.members, &mut all_members)
        .await
    else {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    };

    post_graph_plan_and_briefs(&ctx, &coordinator, &admitted, &plan.clean_summary).await?;

    run_dag_plan_and_handoff(
        &ctx,
        &mut lifecycle,
        &all_members,
        false,
        0,
        &BTreeSet::new(),
        true,
        capture_baseline,
    )
    .await
}

/// Drive a Manual `ExecutionPlanKind::Graph` run (or resumed `Graph` run) strictly through
/// `heterarchy-dag-engine` [`DagPlan`], [`verify_wave_with_fallback`], [`QuiescenceTracker`],
/// and [`execute_handoff_intent`].
pub(crate) async fn run_manual_graph_lifecycle(
    ctx: DagRunDriverContext,
    members: Vec<DriverMemberSlot>,
    start_from_wave_index: usize,
    reused_roster_names: &[String],
) -> Option<CoordinatorSynthesisDisposition> {
    let Ok(mut lifecycle) = DagRunLifecycleController::new(runtime_policy_for_context(&ctx)) else {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    };
    let normalized_reused: BTreeSet<String> = reused_roster_names
        .iter()
        .map(|raw| normalize_roster_key(raw))
        .filter(|name| !name.is_empty())
        .collect();

    let capture_baseline = ctx.capture_baseline.unwrap_or(false);
    run_dag_plan_and_handoff(
        &ctx,
        &mut lifecycle,
        &members,
        true,
        start_from_wave_index,
        &normalized_reused,
        true,
        capture_baseline,
    )
    .await
}

#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
async fn run_dag_plan_and_handoff(
    ctx: &DagRunDriverContext,
    lifecycle: &mut DagRunLifecycleController,
    all_members: &[DriverMemberSlot],
    include_coordinators: bool,
    start_from_wave_index: usize,
    reused_roster_names: &BTreeSet<String>,
    relay_author_reports: bool,
    capture_baseline: bool,
) -> Option<CoordinatorSynthesisDisposition> {
    let members_by_id: BTreeMap<Uuid, DriverMemberSlot> = all_members
        .iter()
        .map(|slot| (slot.member_id, slot.clone()))
        .collect();
    let verifiers: Vec<DriverMemberSlot> = all_members
        .iter()
        .filter(|slot| slot.role == DagRunRoleKind::Verifier)
        .cloned()
        .collect();
    let verifier_mentions = verifiers
        .iter()
        .map(|slot| format!("@{}", slot.roster_name))
        .collect::<Vec<_>>()
        .join(" ");
    let reviewers: Vec<DriverMemberSlot> = all_members
        .iter()
        .filter(|slot| slot.role == DagRunRoleKind::Reviewer)
        .cloned()
        .collect();
    let reviewer_mentions = reviewers
        .iter()
        .map(|slot| format!("@{}", slot.roster_name))
        .collect::<Vec<_>>()
        .join(" ");
    let reviewer_gate_active = ctx
        .convergence_loop
        .is_some_and(|spec| spec.require_reviewer_gate)
        && !reviewers.is_empty();
    let mut reviewer_gate_executed = false;
    let roster = AcceptanceRoster::new(
        all_members,
        &members_by_id,
        &verifiers,
        &verifier_mentions,
        relay_author_reports,
    );

    let dag_plan = match build_dag_plan_for_members(all_members, include_coordinators) {
        Ok(Some(plan)) => plan,
        Ok(None) => {
            let handoff = HandoffInputs {
                has_authors: false,
                approved_verifiers: Vec::new(),
                dag_revision: 1,
                baseline: None,
            };
            return finish_with_acceptance_gate(ctx, lifecycle, &roster, handoff).await;
        }
        Err(plan_err) => {
            escalate_graph_human_review(
                ctx,
                &format!("DAG plan validation failed closed: {plan_err}"),
            )
            .await;
            return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
        }
    };

    let mut latest_approved_verifiers: Vec<ApprovedVerifierInput> = Vec::new();
    let mut dag_revision: u64 = 1;
    let mut baseline: Option<String> = None;
    let mut baseline_pending = capture_baseline && ctx.recovered_baseline.is_none();
    let team_roundtable = resolve_team_roundtable_context(ctx).await;
    let verifier_roster_names: BTreeSet<String> = verifiers
        .iter()
        .map(|slot| slot.roster_name.clone())
        .collect();

    for planned_wave in dag_plan.waves() {
        if ctx.is_cancelled() {
            return None;
        }
        if planned_wave.wave_index < start_from_wave_index {
            continue;
        }
        let active_slots: Vec<DriverMemberSlot> = planned_wave
            .node_ids
            .iter()
            .filter_map(|id| members_by_id.get(id).cloned())
            .filter(|slot| !reused_roster_names.contains(&normalize_roster_key(&slot.roster_name)))
            .collect();
        if active_slots.is_empty() {
            continue;
        }
        if reviewer_gate_active
            && reviewer_gate_executed
            && active_slots
                .iter()
                .all(|slot| slot.role == DagRunRoleKind::Reviewer)
        {
            continue;
        }
        let wave_has_authors = active_slots
            .iter()
            .any(|slot| matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper));
        if baseline_pending && wave_has_authors {
            baseline_pending = false;
            if let Some(verifier) = verifiers.first() {
                baseline = capture_acceptance_baseline(ctx, lifecycle.quiescence(), verifier).await;
            }
            if ctx.is_cancelled() {
                return None;
            }
        }

        let use_inline_reviewers = reviewer_gate_active && wave_has_authors;
        if use_inline_reviewers {
            reviewer_gate_executed = true;
        }
        let wave = WaveRound {
            label: format!("Wave {}", planned_wave.wave_index),
            node_order: &planned_wave.node_ids,
            members_by_id: &members_by_id,
            reviewers: if use_inline_reviewers {
                &reviewers
            } else {
                &[]
            },
            reviewer_mentions: if use_inline_reviewers {
                &reviewer_mentions
            } else {
                ""
            },
            verifiers: &verifiers,
            verifier_mentions: &verifier_mentions,
            relay_author_reports,
        };
        match drive_wave_until_accepted_with_roundtable(
            ctx,
            lifecycle,
            &wave,
            active_slots,
            &mut dag_revision,
            team_roundtable.as_ref(),
            &verifier_roster_names,
        )
        .await
        {
            WaveRoundOutcome::Accepted { approved_verifiers } => {
                if let Some(approved) = approved_verifiers {
                    latest_approved_verifiers = approved;
                }
            }
            WaveRoundOutcome::Stopped(disposition) => return disposition,
        }
    }

    if ctx.is_cancelled() {
        return None;
    }

    let has_authors = all_members
        .iter()
        .any(|slot| matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper));
    if has_authors && !verifiers.is_empty() && latest_approved_verifiers.is_empty() {
        let fallback_authors: Vec<DriverMemberSlot> = all_members
            .iter()
            .filter(|slot| matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper))
            .cloned()
            .collect();
        let fallback_candidates: Vec<NodeCandidate> = fallback_authors
            .iter()
            .map(|slot| NodeCandidate {
                node_id: slot.member_id,
                attempt_ordinal: 1,
                candidate_tree_blake3: compute_node_output_digest(
                    slot.member_id,
                    1,
                    &slot.objective,
                ),
                written_paths: slot.write_files.clone(),
            })
            .collect();
        let port = DriverWaveVerificationPort::new(
            ctx.clone(),
            lifecycle.quiescence().clone(),
            verifiers.clone(),
            &fallback_authors,
            ctx.baseline_tree_blake3,
        );
        match verify_wave_with_fallback(
            ctx.workspace_id,
            &ctx.state.verification_queue,
            &port,
            &fallback_candidates,
        )
        .await
        {
            Ok(report) if report.rejected.is_empty() => {
                latest_approved_verifiers = port.approved_verifiers();
            }
            Ok(_) => {
                escalate_graph_human_review(
                    ctx,
                    "DAG resume verifier quorum rejected previously completed author candidates",
                )
                .await;
                return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
            }
            Err(err) => {
                escalate_graph_human_review(
                    ctx,
                    &format!("DAG resume verification port failed closed: {err}"),
                )
                .await;
                return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
            }
        }
        if ctx.is_cancelled() {
            return None;
        }
    }

    let handoff = HandoffInputs {
        has_authors,
        approved_verifiers: latest_approved_verifiers,
        dag_revision,
        baseline,
    };
    finish_with_acceptance_gate(ctx, lifecycle, &roster, handoff).await
}

/// Inputs shared by every round of one wave (or acceptance fix round) until it is accepted.
struct WaveRound<'a> {
    label: String,
    node_order: &'a [Uuid],
    members_by_id: &'a BTreeMap<Uuid, DriverMemberSlot>,
    reviewers: &'a [DriverMemberSlot],
    reviewer_mentions: &'a str,
    verifiers: &'a [DriverMemberSlot],
    verifier_mentions: &'a str,
    relay_author_reports: bool,
}

enum WaveRoundOutcome {
    /// Every node was accepted; `approved_verifiers` is the latest verification result, if any ran.
    Accepted {
        approved_verifiers: Option<Vec<ApprovedVerifierInput>>,
    },
    /// The driver must stop with this disposition (`None` when cancelled).
    Stopped(Option<CoordinatorSynthesisDisposition>),
}

fn runtime_policy_for_context(ctx: &DagRunDriverContext) -> RuntimePolicy {
    let mut policy = RuntimePolicy::default();
    if let Some(spec) = ctx.convergence_loop {
        let cap = spec.max_rounds.max(1);
        policy.max_attempts_per_node = policy.max_attempts_per_node.max(cap);
        policy.max_replans_per_run = policy.max_replans_per_run.max(cap);
    }
    policy
}

/// Admit, dispatch, and verify `active_slots`, replanning only failing or rejected nodes under
/// the lifecycle's attempt and replan budgets until every node is accepted.
async fn drive_wave_until_accepted(
    ctx: &DagRunDriverContext,
    lifecycle: &mut DagRunLifecycleController,
    wave: &WaveRound<'_>,
    active_slots: Vec<DriverMemberSlot>,
    dag_revision: &mut u64,
) -> WaveRoundOutcome {
    let empty_verifiers = BTreeSet::new();
    drive_wave_until_accepted_with_roundtable(
        ctx,
        lifecycle,
        wave,
        active_slots,
        dag_revision,
        None,
        &empty_verifiers,
    )
    .await
}

#[allow(clippy::too_many_lines)]
async fn drive_wave_until_accepted_with_roundtable(
    ctx: &DagRunDriverContext,
    lifecycle: &mut DagRunLifecycleController,
    wave: &WaveRound<'_>,
    mut active_slots: Vec<DriverMemberSlot>,
    dag_revision: &mut u64,
    team_roundtable: Option<&TeamRoundTableContext>,
    verifier_roster_names: &BTreeSet<String>,
) -> WaveRoundOutcome {
    let mut wave_accepted_candidates: BTreeMap<Uuid, NodeCandidate> = BTreeMap::new();
    let mut author_outputs: BTreeMap<Uuid, String> = BTreeMap::new();
    let mut approved_verifiers = None;
    let mut roundtable_rounds_used: u32 = 0;
    let convergence_enabled = ctx.convergence_loop.is_some()
        && active_slots
            .iter()
            .any(|slot| matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper));
    let mut convergence = if convergence_enabled {
        let starting_ordinal = ctx.next_convergence_round_ordinal();
        ctx.convergence_loop.map(|spec| {
            ConvergenceLoopController::with_starting_round_ordinal(spec, starting_ordinal)
        })
    } else {
        None
    };
    let required_criteria_ids = if convergence_enabled {
        ctx.load_declared_acceptance_criterion_ids().await
    } else {
        Vec::new()
    };
    let mut pending_rejection_feedback: Vec<String> = Vec::new();
    loop {
        if ctx.is_cancelled() {
            return WaveRoundOutcome::Stopped(None);
        }
        let round_ordinal = convergence
            .as_ref()
            .map_or(1, ConvergenceLoopController::next_round_ordinal);
        let mut admitted_attempts: BTreeMap<Uuid, u32> = BTreeMap::new();
        for slot in &active_slots {
            match lifecycle.admit_node_attempt(slot.member_id) {
                NodeAttemptDecision::Admitted { attempt_ordinal } => {
                    admitted_attempts.insert(slot.member_id, attempt_ordinal);
                    ctx.set_next_turn_handoff_hint(
                        slot.member_id,
                        TurnHandoffDispatchHint {
                            round_ordinal,
                            attempt_ordinal,
                            write_files: slot.write_files.clone(),
                            rejection_feedback: pending_rejection_feedback.clone(),
                        },
                    );
                }
                NodeAttemptDecision::EscalatedToHumanReview { reason, .. } => {
                    escalate_graph_human_review(ctx, &format_human_review_reason(reason)).await;
                    return WaveRoundOutcome::Stopped(Some(
                        CoordinatorSynthesisDisposition::HoldUnresolved,
                    ));
                }
            }
        }

        let relay_mentions = if wave.reviewers.is_empty() {
            wave.verifier_mentions
        } else {
            wave.reviewer_mentions
        };
        let (completed_authors, completed_outputs, failed_nodes) = dispatch_dag_wave_nodes(
            ctx,
            lifecycle.quiescence(),
            &active_slots,
            &admitted_attempts,
            relay_mentions,
            wave.relay_author_reports,
            team_roundtable.is_some(),
            verifier_roster_names,
        )
        .await;
        if ctx.is_cancelled() {
            return WaveRoundOutcome::Stopped(None);
        }

        for candidate in completed_authors {
            wave_accepted_candidates.insert(candidate.node_id, candidate);
        }
        author_outputs.extend(completed_outputs);

        let mut retry_node_ids: BTreeSet<Uuid> = failed_nodes.into_iter().collect();

        // Stage 2: Bounded intra-team `@mention` reactive round-table loop for team-bound runs.
        // Runs once Stage 1 specialist drafts succeed and before independent verification so
        // teammates debate, critique, and refine back-and-forth without endless re-waking.
        if team_roundtable.is_some()
            && retry_node_ids.is_empty()
            && !wave_accepted_candidates.is_empty()
        {
            match run_intra_team_roundtable_loop(
                ctx,
                lifecycle.quiescence(),
                wave.members_by_id,
                &mut wave_accepted_candidates,
                &mut author_outputs,
                &mut roundtable_rounds_used,
                IntraTeamRoundTablePolicy::default(),
            )
            .await
            {
                RoundTableLoopOutcome::Completed { .. } => {}
                RoundTableLoopOutcome::Cancelled => return WaveRoundOutcome::Stopped(None),
            }
        }

        if !wave_accepted_candidates.is_empty() {
            let ordered_candidates: Vec<NodeCandidate> = wave
                .node_order
                .iter()
                .filter_map(|id| wave_accepted_candidates.get(id).cloned())
                .collect();
            let wave_authors: Vec<DriverMemberSlot> = ordered_candidates
                .iter()
                .filter_map(|c| wave.members_by_id.get(&c.node_id).cloned())
                .collect();

            if let Some(controller) = convergence.as_mut() {
                let all_author_names: Vec<String> = wave_authors
                    .iter()
                    .map(|slot| slot.roster_name.clone())
                    .collect();
                let worker_attempt = ordered_candidates
                    .iter()
                    .map(|c| c.attempt_ordinal)
                    .max()
                    .unwrap_or(1);
                let (candidate_tree_hex, diff_digest_hex) =
                    compute_round_tree_and_diff_hex(ctx, &ordered_candidates, &author_outputs)
                        .await;
                let reviewer_gate = run_reviewer_fast_fail_gate(
                    ctx,
                    lifecycle.quiescence(),
                    wave.reviewers,
                    &all_author_names,
                    round_ordinal,
                )
                .await;
                if ctx.is_cancelled() {
                    return WaveRoundOutcome::Stopped(None);
                }

                if reviewer_gate.verdict == ReviewerVerdictKind::Rejected {
                    let summary = reviewer_gate
                        .rejection_summary
                        .as_deref()
                        .unwrap_or("reviewer rejected wave candidate before verification");
                    let transition = controller.evaluate_reviewer_fast_fail(
                        worker_attempt,
                        Some(candidate_tree_hex),
                        diff_digest_hex,
                        summary,
                    );
                    match transition {
                        ConvergenceRoundTransition::EscalateHumanReview {
                            round_record,
                            reason,
                            ..
                        } => {
                            ctx.record_convergence_round(&round_record).await;
                            escalate_graph_human_review(ctx, &reason).await;
                            return WaveRoundOutcome::Stopped(Some(
                                CoordinatorSynthesisDisposition::HoldUnresolved,
                            ));
                        }
                        ConvergenceRoundTransition::ReworkNextRound {
                            round_record,
                            rejection_feedback,
                        } => {
                            ctx.record_convergence_round(&round_record).await;
                            pending_rejection_feedback = rejection_feedback;
                            mark_defective_authors_for_retry(
                                &wave_authors,
                                &reviewer_gate.defective_names,
                                &mut wave_accepted_candidates,
                                &mut retry_node_ids,
                            );
                        }
                        ConvergenceRoundTransition::Converged { round_record } => {
                            ctx.record_convergence_round(&round_record).await;
                        }
                    }
                } else {
                    let port = DriverWaveVerificationPort::new(
                        ctx.clone(),
                        lifecycle.quiescence().clone(),
                        wave.verifiers.to_vec(),
                        &wave_authors,
                        ctx.baseline_tree_blake3,
                    )
                    .with_convergence_context(round_ordinal, Some(candidate_tree_hex.clone()));
                    let report = match verify_wave_with_fallback(
                        ctx.workspace_id,
                        &ctx.state.verification_queue,
                        &port,
                        &ordered_candidates,
                    )
                    .await
                    {
                        Ok(report) => report,
                        Err(err) => {
                            escalate_graph_human_review(
                                ctx,
                                &format!("DAG wave verification port failed closed: {err}"),
                            )
                            .await;
                            return WaveRoundOutcome::Stopped(Some(
                                CoordinatorSynthesisDisposition::HoldUnresolved,
                            ));
                        }
                    };
                    if ctx.is_cancelled() {
                        return WaveRoundOutcome::Stopped(None);
                    }

                    let verifier_outputs = port.verifier_outputs();
                    let envelope = build_round_completion_envelope(
                        &verifier_outputs,
                        &candidate_tree_hex,
                        &required_criteria_ids,
                    );
                    let verifier_outcome = if report.rejected.is_empty() {
                        VerifierOutcomeKind::Passed
                    } else {
                        VerifierOutcomeKind::Failed
                    };
                    let failure_summary = report
                        .rejected
                        .first()
                        .map(|rejected| rejected.failure.summary.as_str());
                    let transition = controller.evaluate_verifier_round(
                        worker_attempt,
                        reviewer_gate.verdict,
                        verifier_outcome,
                        Some(&envelope),
                        Some(candidate_tree_hex),
                        diff_digest_hex,
                        failure_summary,
                    );
                    match transition {
                        ConvergenceRoundTransition::Converged { round_record } => {
                            ctx.record_convergence_round(&round_record).await;
                            approved_verifiers = Some(port.approved_verifiers());
                            pending_rejection_feedback.clear();
                        }
                        ConvergenceRoundTransition::EscalateHumanReview {
                            round_record,
                            reason,
                            ..
                        } => {
                            ctx.record_convergence_round(&round_record).await;
                            escalate_graph_human_review(ctx, &reason).await;
                            return WaveRoundOutcome::Stopped(Some(
                                CoordinatorSynthesisDisposition::HoldUnresolved,
                            ));
                        }
                        ConvergenceRoundTransition::ReworkNextRound {
                            round_record,
                            rejection_feedback,
                        } => {
                            ctx.record_convergence_round(&round_record).await;
                            pending_rejection_feedback = rejection_feedback;
                            if report.rejected.is_empty() {
                                for candidate in &ordered_candidates {
                                    wave_accepted_candidates.remove(&candidate.node_id);
                                    retry_node_ids.insert(candidate.node_id);
                                }
                            } else {
                                for rejected in &report.rejected {
                                    wave_accepted_candidates.remove(&rejected.candidate.node_id);
                                    retry_node_ids.insert(rejected.candidate.node_id);
                                }
                            }
                        }
                    }
                }
            } else {
                let port = DriverWaveVerificationPort::new(
                    ctx.clone(),
                    lifecycle.quiescence().clone(),
                    wave.verifiers.to_vec(),
                    &wave_authors,
                    ctx.baseline_tree_blake3,
                );
                let report = match verify_wave_with_fallback(
                    ctx.workspace_id,
                    &ctx.state.verification_queue,
                    &port,
                    &ordered_candidates,
                )
                .await
                {
                    Ok(report) => report,
                    Err(err) => {
                        escalate_graph_human_review(
                            ctx,
                            &format!("DAG wave verification port failed closed: {err}"),
                        )
                        .await;
                        return WaveRoundOutcome::Stopped(Some(
                            CoordinatorSynthesisDisposition::HoldUnresolved,
                        ));
                    }
                };
                if ctx.is_cancelled() {
                    return WaveRoundOutcome::Stopped(None);
                }
                approved_verifiers = Some(port.approved_verifiers());
                for rejected in &report.rejected {
                    wave_accepted_candidates.remove(&rejected.candidate.node_id);
                    retry_node_ids.insert(rejected.candidate.node_id);
                }
            }
        }

        if retry_node_ids.is_empty() {
            ctx.state
                .dag_run_drivers
                .set_lifecycle_state(ctx.dag_run_id, None);
            return WaveRoundOutcome::Accepted { approved_verifiers };
        }

        // Quiescence-gated replan transition before retrying ONLY failing/rejected nodes.
        match lifecycle.request_replan().await {
            ReplanTransitionOutcome::ReplanAdmitted { replan_ordinal, .. } => {
                *dag_revision = dag_revision.saturating_add(1);
                ctx.state.dag_run_drivers.set_lifecycle_state(
                    ctx.dag_run_id,
                    Some(OrchestrationRunStatus::ReplanRequested),
                );
                let retry_slots: Vec<DriverMemberSlot> = retry_node_ids
                    .iter()
                    .filter_map(|id| wave.members_by_id.get(id).cloned())
                    .collect();
                let mentions = retry_slots
                    .iter()
                    .map(|slot| format!("@{}", slot.roster_name))
                    .collect::<Vec<_>>()
                    .join(" ");
                let replan_body = if pending_rejection_feedback.is_empty() {
                    format!(
                        "{} replan #{replan_ordinal}: fix isolated node failure(s) while preserving accepted sibling work.",
                        wave.label
                    )
                } else {
                    format!(
                        "{} replan #{replan_ordinal} (round {} rework):\n{}",
                        wave.label,
                        round_ordinal.saturating_add(1),
                        pending_rejection_feedback.join("\n")
                    )
                };
                let _ = ctx
                    .post_event_chunks(None, &mentions, &replan_body, "\n", None)
                    .await;
                active_slots = retry_slots;
            }
            ReplanTransitionOutcome::EscalatedToHumanReview { reason, .. } => {
                escalate_graph_human_review(ctx, &format_human_review_reason(reason)).await;
                return WaveRoundOutcome::Stopped(Some(
                    CoordinatorSynthesisDisposition::HoldUnresolved,
                ));
            }
        }
    }
}

fn mark_defective_authors_for_retry(
    wave_authors: &[DriverMemberSlot],
    defective_names: &BTreeSet<String>,
    wave_accepted_candidates: &mut BTreeMap<Uuid, NodeCandidate>,
    retry_node_ids: &mut BTreeSet<Uuid>,
) {
    let mut matched = false;
    for author in wave_authors {
        if defective_names.contains(&author.roster_name) {
            wave_accepted_candidates.remove(&author.member_id);
            retry_node_ids.insert(author.member_id);
            matched = true;
        }
    }
    if !matched {
        for author in wave_authors {
            wave_accepted_candidates.remove(&author.member_id);
            retry_node_ids.insert(author.member_id);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_dag_wave_nodes(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    slots: &[DriverMemberSlot],
    admitted_attempts: &BTreeMap<Uuid, u32>,
    relay_mentions: &str,
    relay_author_reports: bool,
    relay_team_coordinator_kickoff: bool,
    verifier_roster_names: &BTreeSet<String>,
) -> (Vec<NodeCandidate>, BTreeMap<Uuid, String>, Vec<Uuid>) {
    let mut join_set = JoinSet::new();
    for slot in slots.iter().cloned() {
        let ctx = ctx.clone();
        let quiescence = quiescence.clone();
        let attempt_ordinal = admitted_attempts.get(&slot.member_id).copied().unwrap_or(1);
        let relay_header = relay_mentions.to_owned();
        let verifier_names = verifier_roster_names.clone();
        join_set.spawn(async move {
            let _turn_guard = quiescence.track_in_flight_turn();
            let turn = ctx.dispatch_member_turn(&slot).await;
            let is_author = matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper);
            if relay_author_reports
                && is_author
                && turn.outcome == DriverTurnOutcome::Done
                && !ctx.is_cancelled()
                && !turn.clean_output.is_empty()
            {
                let _ = ctx
                    .post_event_chunks(
                        Some(slot.member_id),
                        &relay_header,
                        &turn.clean_output,
                        "\n",
                        None,
                    )
                    .await;
            } else if relay_team_coordinator_kickoff
                && slot.role == DagRunRoleKind::Coordinator
                && turn.outcome == DriverTurnOutcome::Done
                && !ctx.is_cancelled()
                && !turn.clean_output.is_empty()
            {
                post_team_coordinator_kickoff_if_needed(
                    &ctx,
                    &slot,
                    &turn.clean_output,
                    &verifier_names,
                )
                .await;
            }
            (slot, attempt_ordinal, turn)
        });
    }

    let mut completed_authors = Vec::new();
    let mut completed_outputs = BTreeMap::new();
    let mut failed_nodes = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        let Ok((slot, attempt_ordinal, turn)) = joined else {
            continue;
        };
        if turn.outcome != DriverTurnOutcome::Done {
            failed_nodes.push(slot.member_id);
            continue;
        }
        if matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper) {
            let candidate_tree_blake3 =
                compute_node_output_digest(slot.member_id, attempt_ordinal, &turn.clean_output);
            completed_outputs.insert(slot.member_id, turn.clean_output);
            completed_authors.push(NodeCandidate {
                node_id: slot.member_id,
                attempt_ordinal,
                candidate_tree_blake3,
                written_paths: slot.write_files,
            });
        }
    }
    (completed_authors, completed_outputs, failed_nodes)
}

async fn commit_graph_handoff_intent(
    ctx: &DagRunDriverContext,
    lifecycle: &DagRunLifecycleController,
    has_authors: bool,
    approved_verifiers: &[ApprovedVerifierInput],
    dag_revision: u64,
) -> Option<CoordinatorSynthesisDisposition> {
    if ctx.is_cancelled() {
        return None;
    }
    if !run_stage3_team_convergence_synthesis_if_needed(
        ctx,
        lifecycle.quiescence(),
        has_authors,
        approved_verifiers,
    )
    .await
    {
        return None;
    }
    let Some((commit_oid, verified_tree_blake3)) = ctx.capture_converged_anchor().await else {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    };
    let journal = InMemoryHandoffIntentJournal::new();
    let port = DriverHandoffCommitPort {
        ctx: ctx.clone(),
        has_authors,
        approved_verifiers: approved_verifiers.to_vec(),
        commit_oid,
        verified_tree_blake3,
    };
    let key = HandoffIntentKey {
        run_id: ctx.dag_run_id,
        dag_revision,
        node_id: ctx.dag_run_id,
        attempt_ordinal: 1,
    };
    let outcome = execute_handoff_intent(
        key,
        verified_tree_blake3,
        &journal,
        &port,
        lifecycle.quiescence(),
    )
    .await;
    match outcome {
        Ok(result) if result.is_committed() => {
            ctx.award_settlement_work_credits_if_settled().await;
            ctx.state
                .dag_run_drivers
                .set_lifecycle_state(ctx.dag_run_id, None);
            Some(CoordinatorSynthesisDisposition::Delivered)
        }
        _ => Some(CoordinatorSynthesisDisposition::HoldUnresolved),
    }
}

async fn escalate_graph_human_review(ctx: &DagRunDriverContext, reason: &str) {
    ctx.state
        .dag_run_drivers
        .set_lifecycle_state(ctx.dag_run_id, Some(OrchestrationRunStatus::HumanReview));
    let _ = ctx
        .post_event_chunks(
            None,
            "[hold]",
            &format!("HUMAN_REVIEW required: {reason}"),
            "\n",
            None,
        )
        .await;
}

fn format_human_review_reason(reason: HumanReviewReason) -> String {
    match reason {
        HumanReviewReason::NodeAttemptBudgetExhausted {
            node_id,
            max_attempts,
        } => format!("DAG node {node_id} exhausted max_attempts_per_node ({max_attempts})"),
        HumanReviewReason::ReplanBudgetExhausted { max_replans } => {
            format!("DAG run exhausted max_replans_per_run ({max_replans})")
        }
        HumanReviewReason::QuiescenceTimeout(timeout) => {
            format!("quiescence barrier timed out: {timeout}")
        }
    }
}

async fn post_graph_plan_and_briefs(
    ctx: &DagRunDriverContext,
    coordinator: &DriverMemberSlot,
    admitted: &[DriverMemberSlot],
    clean_summary: &str,
) -> Option<()> {
    let mut plan_lines: Vec<String> = admitted
        .iter()
        .map(|slot| {
            format!(
                "{}: {}",
                slot.roster_name,
                summarize_single_line_objective(&slot.objective)
            )
        })
        .collect();
    if !clean_summary.trim().is_empty() {
        plan_lines.push(String::new());
        plan_lines.push(clean_summary.trim().to_owned());
    }
    let _ = ctx
        .post_event_chunks(
            Some(coordinator.member_id),
            "",
            &plan_lines.join("\n"),
            "\n",
            None,
        )
        .await;

    for member in admitted {
        if ctx.is_cancelled() {
            return None;
        }
        let header = format!("@{}", member.roster_name);
        let _ = ctx
            .post_event_chunks(
                Some(coordinator.member_id),
                &header,
                &member.objective,
                "\n",
                None,
            )
            .await;
    }
    Some(())
}

async fn plan_dag_recruitment_with_followup(
    ctx: &DagRunDriverContext,
    coordinator: &DriverMemberSlot,
    raw_coordinator_response: &str,
    quiescence: &QuiescenceTracker,
) -> Option<(
    heterarchy_orchestration_runtime::dag_run_autonomous::AutonomousRecruitmentPlan,
    String,
)> {
    let available_providers = ctx.available_cli_providers();
    let excluded_models = ctx.effective_excluded_models().await;
    let existing_names = vec![coordinator.roster_name.clone()];
    let catalog = ctx
        .state
        .model_catalog_store
        .as_ref()
        .map_or_else(active_model_catalog, |store| store.active());
    let run_plan = |response: &str, allow_fallback: bool| {
        plan_autonomous_recruitment_in(
            &catalog,
            &PlanAutonomousRecruitmentParams {
                coordinator_response: response,
                original_prompt: &ctx.original_prompt,
                max_members: ctx.max_members,
                excluded_models: &excluded_models,
                coordinator_model_id: &coordinator.model_id,
                coordinator_provider: coordinator.provider,
                coordinator_effect: &coordinator.effect,
                available_providers: &available_providers,
                existing_roster_names: &existing_names,
                allow_fallback,
                task_lane: ctx.task_lane,
            },
        )
    };

    let mut plan = run_plan(raw_coordinator_response, false);
    let mut plan_source = raw_coordinator_response.to_owned();
    if plan.members.is_empty()
        && ctx.max_members > 1
        && !raw_coordinator_response.trim().is_empty()
        && !contains_no_recruitment_needed(raw_coordinator_response)
    {
        let follow_up = request_missing_dag_recruit_fence(ctx, coordinator, quiescence).await;
        if ctx.is_cancelled() {
            return None;
        }
        let combined = match follow_up {
            Some(text) => format!("{}\n\n{text}", plan.clean_summary),
            None => raw_coordinator_response.to_owned(),
        };
        plan = run_plan(&combined, true);
        plan_source = combined;
    }
    Some((plan, plan_source))
}

async fn request_missing_dag_recruit_fence(
    ctx: &DagRunDriverContext,
    coordinator: &DriverMemberSlot,
    quiescence: &QuiescenceTracker,
) -> Option<String> {
    if ctx.is_cancelled() || ctx.max_total_turns <= 2 {
        return None;
    }
    let header = format!("@{}", coordinator.roster_name);
    let _ = ctx
        .post_event_chunks(None, &header, MISSING_DAG_RECRUIT_FOLLOWUP, "\n", None)
        .await;
    let follow_up = {
        let _guard = quiescence.track_in_flight_turn();
        ctx.dispatch_member_turn(coordinator).await
    };
    if follow_up.outcome != DriverTurnOutcome::Done || ctx.is_cancelled() {
        return None;
    }
    let trimmed = follow_up.clean_output.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn summarize_single_line_objective(brief: &str) -> String {
    let first = brief
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("Assigned DAG stage execution");
    let compact: String = first.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = compact.chars();
    let prefix: String = chars.by_ref().take(219).collect();
    if chars.next().is_some() {
        format!("{prefix}…")
    } else {
        prefix
    }
}

fn normalize_roster_key(raw: &str) -> String {
    raw.trim().trim_start_matches('@').to_ascii_lowercase()
}

fn compute_node_output_digest(node_id: Uuid, attempt_ordinal: u32, output: &str) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"heterarchy.dag.node-candidate.v1\0");
    hasher.update(node_id.as_bytes());
    hasher.update(&attempt_ordinal.to_be_bytes());
    hasher.update(output.as_bytes());
    let mut digest = *hasher.finalize().as_bytes();
    if digest.iter().all(|&b| b == digest[0]) {
        digest[0] = digest[0].wrapping_add(1);
    }
    digest
}

fn compute_candidates_tree_digest(candidates: &[NodeCandidate]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"heterarchy.dag.wave-verified.v1\0");
    for candidate in candidates {
        hasher.update(candidate.node_id.as_bytes());
        hasher.update(&candidate.candidate_tree_blake3);
    }
    let mut digest = *hasher.finalize().as_bytes();
    if digest.iter().all(|&b| b == digest[0]) {
        digest[0] = digest[0].wrapping_add(1);
    }
    digest
}

#[cfg(test)]
mod tests {
    use super::*;
    use heterarchy_orchestration_sessions::{AgentProfileId, CliEngine};

    fn sample_slot(
        id: u128,
        name: &str,
        role: DagRunRoleKind,
        write_files: &[&str],
    ) -> Result<DriverMemberSlot, Box<dyn std::error::Error>> {
        Ok(DriverMemberSlot {
            member_id: Uuid::from_u128(id),
            roster_name: name.to_owned(),
            role,
            profile_id: AgentProfileId::from_uuid(Uuid::from_u128(id + 0x1000))?,
            provider: CliEngine::Codex,
            model_id: "gpt-6-luna".to_owned(),
            effect: "high".to_owned(),
            objective: format!("Execute {name}"),
            allow_subagents: false,
            write_files: write_files.iter().map(|p| (*p).to_owned()).collect(),
        })
    }

    #[test]
    fn dag_plan_orders_coordinator_before_workers_and_serializes_overlapping_write_files()
    -> Result<(), Box<dyn std::error::Error>> {
        let coord = sample_slot(0x1, "coordinator", DagRunRoleKind::Coordinator, &[])?;
        let w1 = sample_slot(0x2, "worker-1", DagRunRoleKind::Worker, &["src/shared.rs"])?;
        let w2 = sample_slot(0x3, "worker-2", DagRunRoleKind::Worker, &["src/shared.rs"])?;
        let w3 = sample_slot(
            0x4,
            "worker-3",
            DagRunRoleKind::Worker,
            &["src/isolated.rs"],
        )?;
        let v1 = sample_slot(0x5, "verifier-1", DagRunRoleKind::Verifier, &[])?;

        let plan = build_dag_plan_for_members(
            &[w1.clone(), coord.clone(), w2.clone(), w3.clone(), v1],
            true,
        )?
        .ok_or("expected non-empty DAG plan")?;
        let waves = plan.waves();
        // Wave 0 = coordinator; overlapping w1 & w2 are split across disjoint sub-batches while
        // non-overlapping w3 joins the first compatible sub-batch.
        assert_eq!(waves.len(), 3);
        assert_eq!(waves[0].node_ids, vec![coord.member_id]);
        assert_eq!(waves[1].node_ids, vec![w1.member_id, w3.member_id]);
        assert_eq!(waves[2].node_ids, vec![w2.member_id]);
        Ok(())
    }

    #[test]
    fn dag_plan_rejects_reserved_root_write_paths_fail_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let coord = sample_slot(0x11, "coordinator", DagRunRoleKind::Coordinator, &[])?;
        let bad_worker = sample_slot(0x12, "worker-bad", DagRunRoleKind::Worker, &[".git/config"])?;
        assert!(matches!(
            build_dag_plan_for_members(&[coord, bad_worker], true),
            Err(DagPlanError::InvalidWritePath { .. })
        ));
        Ok(())
    }

    #[test]
    fn dag_plan_orders_six_role_pipeline_coordinator_researcher_workers_reviewer_synthesizer()
    -> Result<(), Box<dyn std::error::Error>> {
        let coord = sample_slot(0x21, "coordinator", DagRunRoleKind::Coordinator, &[])?;
        let res = sample_slot(0x22, "researcher-1", DagRunRoleKind::Researcher, &[])?;
        let w1 = sample_slot(0x23, "worker-1", DagRunRoleKind::Worker, &["src/a.rs"])?;
        let w2 = sample_slot(0x24, "worker-2", DagRunRoleKind::Worker, &["src/b.rs"])?;
        let rev = sample_slot(0x25, "reviewer-1", DagRunRoleKind::Reviewer, &[])?;
        let synth = sample_slot(0x26, "synthesizer-1", DagRunRoleKind::Synthesizer, &[])?;

        let plan = build_dag_plan_for_members(
            &[
                synth.clone(),
                rev.clone(),
                w2.clone(),
                res.clone(),
                w1.clone(),
                coord.clone(),
            ],
            true,
        )?
        .ok_or("expected non-empty six-role DAG plan")?;
        let waves = plan.waves();
        assert_eq!(waves.len(), 5);
        assert_eq!(waves[0].node_ids, vec![coord.member_id]);
        assert_eq!(waves[1].node_ids, vec![res.member_id]);
        assert_eq!(waves[2].node_ids, vec![w1.member_id, w2.member_id]);
        assert_eq!(waves[3].node_ids, vec![rev.member_id]);
        assert_eq!(waves[4].node_ids, vec![synth.member_id]);
        Ok(())
    }
}
