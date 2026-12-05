//! Full multi-turn `"AUTONOMOUS"` Swarm lifecycle driver:
//! 1. Coordinator Turn 1 -> `swarm-recruit` fence / 1-turn follow-up / prose fallback
//! 2. Admit specialists -> collaborative peer loop (parallel workers -> peer `@mention`
//!    follow-ups -> independent verifiers -> up to 2 targeted repair & re-verify rounds)
//! 3. Coordinator synthesis waves (mid-run recruitment + up to 3 author redispatch waves)
//! 4. Terminal `@mention` neutralization + quorum verdict recording + settlement.

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_operations::SwarmRoleKind;
use heterarchy_orchestration_runtime::swarm_autonomous::{
    CoordinatorSynthesisDisposition, MISSING_RECRUIT_FENCE_FOLLOWUP,
    PlanAutonomousRecruitmentParams, build_verifier_board_wakeup_header,
    build_worker_board_wakeup_header, classify_coordinator_synthesis_disposition,
    classify_verifier_assessment, contains_no_recruitment_needed,
    extract_coordinator_redispatch_targets, extract_mentioned_roster_names,
    neutralize_terminal_board_mentions, plan_autonomous_recruitment,
    required_verifier_quorum_for_authors, resolve_terminal_swarm_disposition,
    strip_leading_done_tag,
};
use tokio::task::JoinSet;
use uuid::Uuid;

use super::context::{
    ApprovedVerifierInput, DriverMemberSlot, DriverTurnOutcome, SwarmDriverContext,
};

const MAX_REPAIR_ROUNDS: usize = 2;
const MAX_COORDINATOR_REDISPATCH_WAVES: usize = 3;

/// Mutable loop state carried across peer collaboration and Coordinator synthesis waves.
pub(crate) struct AutonomousLoopState {
    pub(crate) ctx: SwarmDriverContext,
    pub(crate) coordinator: DriverMemberSlot,
    pub(crate) all_members: Vec<DriverMemberSlot>,
    pub(crate) woken_by_board: BTreeSet<Uuid>,
    pub(crate) initial_brief_posted: BTreeSet<Uuid>,
    pub(crate) turns_used: usize,
    pub(crate) approved_verifiers: Vec<ApprovedVerifierInput>,
    pub(crate) verification_passed: bool,
    pub(crate) aborted_due_to_failure: bool,
    pub(crate) halted_by_inflight_member: bool,
}

impl AutonomousLoopState {
    fn is_halted(&self) -> bool {
        self.aborted_due_to_failure || self.ctx.is_cancelled()
    }

    fn remaining_turns_before_synthesis(&self) -> usize {
        let synthesis_reserve = usize::from(self.ctx.max_total_turns > 4);
        self.ctx
            .max_total_turns
            .saturating_sub(synthesis_reserve)
            .saturating_sub(self.turns_used)
    }
}

/// Drive a fresh `"AUTONOMOUS"` Swarm run from Coordinator Turn 1 to terminal disposition.
pub(crate) async fn run_autonomous_swarm_lifecycle(
    ctx: SwarmDriverContext,
    coordinator: DriverMemberSlot,
) -> Option<CoordinatorSynthesisDisposition> {
    let turn1 = ctx.dispatch_member_turn(&coordinator).await;
    if turn1.outcome != DriverTurnOutcome::Done || ctx.is_cancelled() {
        return None;
    }

    let (plan, coordinator_turns_used, turn1_summary_posted) =
        plan_initial_recruitment_with_followup(&ctx, &coordinator, &turn1.clean_output).await?;

    if !turn1_summary_posted && !plan.clean_summary.is_empty() && !ctx.is_cancelled() {
        let _ = ctx
            .post_board_chunks(
                Some(coordinator.member_id),
                "",
                &plan.clean_summary,
                "\n",
                None,
            )
            .await;
    }

    if plan.members.is_empty() {
        return settle_read_only_coordinator_run(&ctx, &plan.clean_summary).await;
    }
    if ctx.max_total_turns <= coordinator_turns_used || ctx.is_cancelled() {
        return None;
    }

    let mut state = AutonomousLoopState {
        ctx: ctx.clone(),
        coordinator: coordinator.clone(),
        all_members: vec![coordinator.clone()],
        woken_by_board: BTreeSet::new(),
        initial_brief_posted: BTreeSet::from([coordinator.member_id]),
        turns_used: coordinator_turns_used,
        approved_verifiers: Vec::new(),
        verification_passed: false,
        aborted_due_to_failure: false,
        halted_by_inflight_member: false,
    };

    let Ok(admitted) = state
        .ctx
        .admit_recruited_specs(coordinator.member_id, &plan.members, &mut state.all_members)
        .await
    else {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    };
    let initial_workers: Vec<DriverMemberSlot> = admitted
        .into_iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .collect();

    run_collaborative_peer_loop(&mut state, initial_workers).await;
    if state.is_halted() {
        return None;
    }

    finalize_autonomous_synthesis_and_settle(&mut state, &plan.clean_summary).await
}

async fn plan_initial_recruitment_with_followup(
    ctx: &SwarmDriverContext,
    coordinator: &DriverMemberSlot,
    raw_coordinator_response: &str,
) -> Option<(
    heterarchy_orchestration_runtime::swarm_autonomous::AutonomousRecruitmentPlan,
    usize,
    bool,
)> {
    let available_providers = ctx.available_cli_providers();
    let excluded_models = ctx.effective_excluded_models().await;
    let existing_names = vec![coordinator.roster_name.clone()];
    let mut coordinator_turns_used = 1usize;
    let mut turn1_summary_posted = false;

    let run_plan = |response: &str, allow_fallback: bool| {
        plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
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
        })
    };

    let mut plan = run_plan(raw_coordinator_response, false);
    if plan.members.is_empty()
        && ctx.max_members > 1
        && !raw_coordinator_response.trim().is_empty()
        && !contains_no_recruitment_needed(raw_coordinator_response)
    {
        let turn1_summary = plan.clean_summary.clone();
        let follow_up = request_missing_recruit_fence(ctx, coordinator, &turn1_summary).await;
        turn1_summary_posted = !turn1_summary.is_empty();
        if ctx.is_cancelled() {
            return None;
        }
        if let Some(follow_up_text) = follow_up {
            coordinator_turns_used += 1;
            let combined = format!("{turn1_summary}\n\n{follow_up_text}");
            plan = run_plan(&combined, true);
        } else {
            plan = run_plan(raw_coordinator_response, true);
        }
    }
    Some((plan, coordinator_turns_used, turn1_summary_posted))
}

/// Resume an existing `ACTIVE` autonomous Swarm run from durable member/board watermarks.
pub(crate) async fn resume_autonomous_swarm_from_state(
    mut state: AutonomousLoopState,
    initial_queued_workers: Vec<DriverMemberSlot>,
    run_peer_loop_first: bool,
    plan_summary: String,
) -> Option<CoordinatorSynthesisDisposition> {
    ensure_missing_verifier_quorum_on_resume(&mut state, &plan_summary).await;
    if state.is_halted() {
        return None;
    }
    if run_peer_loop_first {
        run_collaborative_peer_loop(&mut state, initial_queued_workers).await;
    }
    if state.is_halted() {
        return None;
    }
    finalize_autonomous_synthesis_and_settle(&mut state, &plan_summary).await
}

async fn ensure_missing_verifier_quorum_on_resume(
    state: &mut AutonomousLoopState,
    plan_summary: &str,
) {
    let author_count = state
        .all_members
        .iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .count();
    let verifier_count = state
        .all_members
        .iter()
        .filter(|m| m.role == SwarmRoleKind::Verifier)
        .count();
    let missing = required_verifier_quorum_for_authors(author_count).saturating_sub(verifier_count);
    let remaining_slots = state
        .ctx
        .max_members
        .saturating_sub(state.all_members.len());
    if author_count == 0 || missing == 0 || remaining_slots == 0 {
        return;
    }
    let to_add = missing.min(remaining_slots);
    let brief_excerpt: String = plan_summary.chars().take(1_200).collect();
    let mut entries = Vec::with_capacity(to_add);
    for idx in 0..to_add {
        let ordinal = verifier_count + idx + 1;
        entries.push(serde_json::json!({
            "rosterName": format!("verifier-{ordinal}"),
            "role": "verifier",
            "model": "",
            "effect": "",
            "allowSubagents": false,
            "brief": format!("Independently verify all worker changes and test gates.\n\nPLAN:\n{brief_excerpt}"),
        }));
    }
    let fence = format!(
        "```swarm-recruit\n{}\n```",
        serde_json::json!({ "members": entries })
    );
    let available_providers = state.ctx.available_cli_providers();
    let excluded_models = state.ctx.effective_excluded_models().await;
    let existing_names: Vec<String> = state
        .all_members
        .iter()
        .map(|m| m.roster_name.clone())
        .collect();
    let plan = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
        coordinator_response: &fence,
        original_prompt: &state.ctx.original_prompt,
        max_members: state.ctx.max_members,
        excluded_models: &excluded_models,
        coordinator_model_id: &state.coordinator.model_id,
        coordinator_provider: state.coordinator.provider,
        coordinator_effect: &state.coordinator.effect,
        available_providers: &available_providers,
        existing_roster_names: &existing_names,
        allow_fallback: false,
    });
    let _ = state
        .ctx
        .admit_recruited_specs(
            state.coordinator.member_id,
            &plan.members,
            &mut state.all_members,
        )
        .await;
}

async fn request_missing_recruit_fence(
    ctx: &SwarmDriverContext,
    coordinator: &DriverMemberSlot,
    turn1_summary: &str,
) -> Option<String> {
    if ctx.is_cancelled() || ctx.max_total_turns <= 2 {
        return None;
    }
    if !turn1_summary.is_empty() {
        let _ = ctx
            .post_board_chunks(Some(coordinator.member_id), "", turn1_summary, "\n", None)
            .await;
    }
    let header = format!("@{}", coordinator.roster_name);
    let _ = ctx
        .post_board_chunks(None, &header, MISSING_RECRUIT_FENCE_FOLLOWUP, "\n", None)
        .await;
    let follow_up = ctx.dispatch_member_turn(coordinator).await;
    if follow_up.outcome != DriverTurnOutcome::Done || ctx.is_cancelled() {
        return None;
    }
    let trimmed = follow_up.clean_output.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

async fn ensure_member_woken_on_board(
    state: &mut AutonomousLoopState,
    member: &DriverMemberSlot,
    wakeup_body: &str,
) {
    let already_posted = state.initial_brief_posted.contains(&member.member_id);
    if already_posted && state.woken_by_board.contains(&member.member_id) {
        return;
    }
    state.initial_brief_posted.insert(member.member_id);
    let header = format!("@{}", member.roster_name);
    let _ = state
        .ctx
        .post_board_chunks(
            Some(state.coordinator.member_id),
            &header,
            wakeup_body,
            "\n",
            Some(&mut state.woken_by_board),
        )
        .await;
}

struct WorkerGroupOutcome {
    outcomes: Vec<DriverTurnOutcome>,
    peer_mention_targets: Vec<String>,
}

async fn run_single_worker_turn_and_post(
    ctx: SwarmDriverContext,
    member: DriverMemberSlot,
    known: BTreeSet<String>,
    verifiers: Vec<String>,
) -> (DriverTurnOutcome, Vec<String>, BTreeSet<Uuid>) {
    let turn = ctx.dispatch_member_turn(&member).await;
    let mut local_woken = BTreeSet::new();
    let mut mentions = Vec::new();
    if turn.outcome == DriverTurnOutcome::Done && !ctx.is_cancelled() {
        mentions = extract_mentioned_roster_names(&turn.clean_output, &known, &member.roster_name);
        let wakeup_header = build_worker_board_wakeup_header(
            &turn.clean_output,
            &member.roster_name,
            &known,
            &verifiers,
        );
        let body = if turn.clean_output.is_empty() {
            "(출력 없음)"
        } else {
            turn.clean_output.as_str()
        };
        let _ = ctx
            .post_board_chunks(
                Some(member.member_id),
                &wakeup_header,
                body,
                "\n",
                Some(&mut local_woken),
            )
            .await;
    }
    (turn.outcome, mentions, local_woken)
}

async fn dispatch_worker_group(
    state: &mut AutonomousLoopState,
    members_to_run: &[DriverMemberSlot],
    fallback_wakeup_body: Option<&str>,
) -> WorkerGroupOutcome {
    let remaining = state.remaining_turns_before_synthesis();
    let runnable: Vec<DriverMemberSlot> = members_to_run.iter().take(remaining).cloned().collect();
    if runnable.is_empty() || state.ctx.is_cancelled() {
        return WorkerGroupOutcome {
            outcomes: Vec::new(),
            peer_mention_targets: Vec::new(),
        };
    }

    let working_ids = state.ctx.inspect_working_member_ids().await;
    if runnable.iter().any(|m| working_ids.contains(&m.member_id)) {
        state.verification_passed = false;
        state.halted_by_inflight_member = true;
        return WorkerGroupOutcome {
            outcomes: Vec::new(),
            peer_mention_targets: Vec::new(),
        };
    }

    for member in &runnable {
        if state.ctx.is_cancelled() {
            return WorkerGroupOutcome {
                outcomes: Vec::new(),
                peer_mention_targets: Vec::new(),
            };
        }
        let body = fallback_wakeup_body.unwrap_or(&member.objective);
        ensure_member_woken_on_board(state, member, body).await;
        state.woken_by_board.remove(&member.member_id);
    }
    state.turns_used += runnable.len();

    let known_roster_names: BTreeSet<String> = state
        .all_members
        .iter()
        .map(|m| m.roster_name.clone())
        .collect();
    let verifier_names: Vec<String> = state
        .all_members
        .iter()
        .filter(|m| m.role == SwarmRoleKind::Verifier)
        .map(|m| m.roster_name.clone())
        .collect();

    let mut join_set = JoinSet::new();
    for member in runnable {
        join_set.spawn(run_single_worker_turn_and_post(
            state.ctx.clone(),
            member,
            known_roster_names.clone(),
            verifier_names.clone(),
        ));
    }

    let mut outcomes = Vec::new();
    let mut peer_set = BTreeSet::new();
    let mut peer_targets = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        if let Ok((outcome, mentions, local_woken)) = joined {
            outcomes.push(outcome);
            state.woken_by_board.extend(local_woken);
            for target in mentions {
                if peer_set.insert(target.clone()) {
                    peer_targets.push(target);
                }
            }
        }
    }

    WorkerGroupOutcome {
        outcomes,
        peer_mention_targets: peer_targets,
    }
}

struct VerifierRoundOutcome {
    approved: Vec<ApprovedVerifierInput>,
    fix_targets: Vec<String>,
}

async fn run_single_verifier_turn_and_post(
    ctx: SwarmDriverContext,
    verifier: DriverMemberSlot,
    known: BTreeSet<String>,
    workers: Vec<String>,
) -> (Option<ApprovedVerifierInput>, Vec<String>, BTreeSet<Uuid>) {
    let turn = ctx.dispatch_member_turn(&verifier).await;
    let mut local_woken = BTreeSet::new();
    if turn.outcome != DriverTurnOutcome::Done || ctx.is_cancelled() {
        return (None, Vec::new(), local_woken);
    }
    let assessment =
        classify_verifier_assessment(&turn.clean_output, &workers, &verifier.roster_name);
    let wakeup_header = build_verifier_board_wakeup_header(
        &turn.clean_output,
        &assessment,
        &verifier.roster_name,
        &known,
    );
    let body = if turn.clean_output.is_empty() {
        "(출력 없음 — 검증 근거 미제출)"
    } else {
        turn.clean_output.as_str()
    };
    let _ = ctx
        .post_board_chunks(
            Some(verifier.member_id),
            &wakeup_header,
            body,
            "\n",
            Some(&mut local_woken),
        )
        .await;
    if assessment.passed {
        (
            Some(ApprovedVerifierInput {
                member_id: verifier.member_id,
                roster_name: verifier.roster_name,
                rationale: assessment.rationale,
            }),
            Vec::new(),
            local_woken,
        )
    } else {
        (None, assessment.fix_targets, local_woken)
    }
}

async fn dispatch_verifier_round(
    state: &mut AutonomousLoopState,
    verifiers: &[DriverMemberSlot],
) -> VerifierRoundOutcome {
    let remaining = state.remaining_turns_before_synthesis();
    let runnable: Vec<DriverMemberSlot> = verifiers.iter().take(remaining).cloned().collect();
    if runnable.is_empty() || state.ctx.is_cancelled() {
        return VerifierRoundOutcome {
            approved: Vec::new(),
            fix_targets: Vec::new(),
        };
    }

    for verifier in &runnable {
        if state.ctx.is_cancelled() {
            return VerifierRoundOutcome {
                approved: Vec::new(),
                fix_targets: Vec::new(),
            };
        }
        let brief = verifier.objective.clone();
        ensure_member_woken_on_board(state, verifier, &brief).await;
        state.woken_by_board.remove(&verifier.member_id);
    }
    state.turns_used += runnable.len();

    let known_roster_names: BTreeSet<String> = state
        .all_members
        .iter()
        .map(|m| m.roster_name.clone())
        .collect();
    let worker_names: Vec<String> = state
        .all_members
        .iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .map(|m| m.roster_name.clone())
        .collect();

    let mut join_set = JoinSet::new();
    for verifier in runnable {
        join_set.spawn(run_single_verifier_turn_and_post(
            state.ctx.clone(),
            verifier,
            known_roster_names.clone(),
            worker_names.clone(),
        ));
    }

    let mut approved = Vec::new();
    let mut fix_set = BTreeSet::new();
    let mut fix_targets = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        if let Ok((maybe_approved, targets, local_woken)) = joined {
            state.woken_by_board.extend(local_woken);
            if let Some(item) = maybe_approved {
                approved.push(item);
            }
            for target in targets {
                if fix_set.insert(target.clone()) {
                    fix_targets.push(target);
                }
            }
        }
    }

    VerifierRoundOutcome {
        approved,
        fix_targets,
    }
}

/// Bounded peer collaboration loop: parallel workers/helpers -> peer `@mention` follow-up
/// round -> independent verifiers -> up to 2 targeted repair & re-verify rounds.
pub(crate) async fn run_collaborative_peer_loop(
    state: &mut AutonomousLoopState,
    initial_workers: Vec<DriverMemberSlot>,
) {
    let mut active_workers = initial_workers;
    let mut repair_round = 0usize;

    while !state.ctx.is_cancelled() && state.turns_used < state.ctx.max_total_turns {
        let fallback_body = (repair_round > 0).then_some(
            "Address the verification defects reported on #main and post updated results.",
        );
        let worker_round = dispatch_worker_group(state, &active_workers, fallback_body).await;

        if state.halted_by_inflight_member {
            state.verification_passed = false;
            return;
        }

        let all_failed_on_initial = repair_round == 0
            && !worker_round.outcomes.is_empty()
            && worker_round
                .outcomes
                .iter()
                .all(|status| *status != DriverTurnOutcome::Done);
        if all_failed_on_initial {
            state.aborted_due_to_failure = true;
            state.ctx.abort_run_due_to_failure().await;
            return;
        }

        let ran_ids: BTreeSet<Uuid> = active_workers.iter().map(|w| w.member_id).collect();
        let peer_followups: Vec<DriverMemberSlot> = state
            .all_members
            .iter()
            .filter(|m| {
                matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper)
                    && !ran_ids.contains(&m.member_id)
                    && worker_round
                        .peer_mention_targets
                        .iter()
                        .any(|target| target == &m.roster_name)
            })
            .cloned()
            .collect();
        if !peer_followups.is_empty() && state.turns_used < state.ctx.max_total_turns {
            let _ = dispatch_worker_group(state, &peer_followups, None).await;
        }

        let verifiers: Vec<DriverMemberSlot> = state
            .all_members
            .iter()
            .filter(|m| m.role == SwarmRoleKind::Verifier)
            .cloned()
            .collect();
        if verifiers.is_empty() || state.turns_used >= state.ctx.max_total_turns {
            state.verification_passed = verifiers.is_empty();
            return;
        }

        let review = dispatch_verifier_round(state, &verifiers).await;
        state.approved_verifiers = review.approved;
        if review.fix_targets.is_empty() {
            let author_count = state
                .all_members
                .iter()
                .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
                .count();
            let run_quorum = usize::try_from(state.ctx.required_verifier_quorum).unwrap_or(1);
            let effective_quorum = run_quorum.max(1).max(
                verifiers
                    .len()
                    .min(required_verifier_quorum_for_authors(author_count.max(1))),
            );
            state.verification_passed = state.approved_verifiers.len() >= effective_quorum;
            return;
        }

        if repair_round >= MAX_REPAIR_ROUNDS || state.turns_used + 2 > state.ctx.max_total_turns {
            state.verification_passed = false;
            return;
        }

        repair_round += 1;
        let all_authors: Vec<DriverMemberSlot> = state
            .all_members
            .iter()
            .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
            .cloned()
            .collect();
        let targeted: Vec<DriverMemberSlot> = all_authors
            .iter()
            .filter(|m| review.fix_targets.iter().any(|t| t == &m.roster_name))
            .cloned()
            .collect();
        active_workers = if targeted.is_empty() {
            all_authors
        } else {
            targeted
        };
    }
}

async fn run_coordinator_synthesis_turn(state: &mut AutonomousLoopState) -> Option<String> {
    if state.ctx.is_cancelled() || state.turns_used >= state.ctx.max_total_turns {
        return None;
    }
    let already_queued = state.woken_by_board.contains(&state.coordinator.member_id)
        || state
            .ctx
            .is_member_wake_queued(state.coordinator.member_id)
            .await;
    if !already_queued {
        let _ = state
            .ctx
            .post_board_chunks(
                None,
                "@coordinator",
                "All recruited workers and verifiers have completed their turns and posted results to #main. Synthesize the final delivery report.",
                "\n",
                Some(&mut state.woken_by_board),
            )
            .await;
    }
    state.woken_by_board.remove(&state.coordinator.member_id);
    state.turns_used += 1;
    let turn = state.ctx.dispatch_member_turn(&state.coordinator).await;
    if turn.outcome != DriverTurnOutcome::Done || state.ctx.is_cancelled() {
        return None;
    }
    Some(turn.clean_output)
}

async fn maybe_handle_mid_run_recruitment(
    state: &mut AutonomousLoopState,
    synthesis_output: &str,
) -> Option<Option<String>> {
    if synthesis_output.is_empty()
        || state.all_members.len() >= state.ctx.max_members
        || state.turns_used + 2 > state.ctx.max_total_turns
    {
        return None;
    }
    let available_providers = state.ctx.available_cli_providers();
    let excluded_models = state.ctx.effective_excluded_models().await;
    let existing_names: Vec<String> = state
        .all_members
        .iter()
        .map(|m| m.roster_name.clone())
        .collect();
    let mid_plan = plan_autonomous_recruitment(&PlanAutonomousRecruitmentParams {
        coordinator_response: synthesis_output,
        original_prompt: &state.ctx.original_prompt,
        max_members: state.ctx.max_members,
        excluded_models: &excluded_models,
        coordinator_model_id: &state.coordinator.model_id,
        coordinator_provider: state.coordinator.provider,
        coordinator_effect: &state.coordinator.effect,
        available_providers: &available_providers,
        existing_roster_names: &existing_names,
        allow_fallback: false,
    });
    if mid_plan.members.is_empty() {
        return None;
    }
    if !mid_plan.clean_summary.is_empty() {
        let _ = state
            .ctx
            .post_board_chunks(
                Some(state.coordinator.member_id),
                "",
                &mid_plan.clean_summary,
                "\n",
                Some(&mut state.woken_by_board),
            )
            .await;
    }
    let extra_admitted = state
        .ctx
        .admit_recruited_specs(
            state.coordinator.member_id,
            &mid_plan.members,
            &mut state.all_members,
        )
        .await
        .ok()?;
    let extra_workers: Vec<DriverMemberSlot> = extra_admitted
        .into_iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .collect();
    run_collaborative_peer_loop(state, extra_workers).await;
    if state.is_halted() {
        return Some(None);
    }
    Some(run_coordinator_synthesis_turn(state).await)
}

async fn try_redispatch_existing_authors(
    state: &mut AutonomousLoopState,
    synthesis_output: &str,
) -> bool {
    if synthesis_output.trim().is_empty() || state.turns_used >= state.ctx.max_total_turns {
        return false;
    }
    let authors: Vec<DriverMemberSlot> = state
        .all_members
        .iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .cloned()
        .collect();
    let author_names: Vec<String> = authors.iter().map(|m| m.roster_name.clone()).collect();
    let target_names = extract_coordinator_redispatch_targets(
        synthesis_output,
        &author_names,
        &state.coordinator.roster_name,
        state.verification_passed,
    );
    if target_names.is_empty() {
        return false;
    }
    let author_by_name: BTreeMap<String, DriverMemberSlot> = authors
        .into_iter()
        .map(|slot| (slot.roster_name.clone(), slot))
        .collect();
    let target_slots: Vec<DriverMemberSlot> = target_names
        .iter()
        .filter_map(|name| author_by_name.get(name).cloned())
        .collect();
    if target_slots.is_empty()
        || state.ctx.max_total_turns.saturating_sub(state.turns_used) < target_slots.len() + 2
    {
        return false;
    }
    let working_ids = state.ctx.inspect_working_member_ids().await;
    if target_slots
        .iter()
        .any(|slot| working_ids.contains(&slot.member_id))
    {
        state.verification_passed = false;
        state.halted_by_inflight_member = true;
        return false;
    }

    let _ = state
        .ctx
        .post_board_chunks(
            Some(state.coordinator.member_id),
            "",
            synthesis_output,
            "\n",
            Some(&mut state.woken_by_board),
        )
        .await;
    for slot in &target_slots {
        state.initial_brief_posted.insert(slot.member_id);
    }
    state.verification_passed = false;
    state.approved_verifiers.clear();
    run_collaborative_peer_loop(state, target_slots).await;
    true
}

async fn run_coordinator_synthesis_waves(state: &mut AutonomousLoopState) -> Option<String> {
    for wave in 0..=MAX_COORDINATOR_REDISPATCH_WAVES {
        let Some(mut synthesis_output) = run_coordinator_synthesis_turn(state).await else {
            return (!state.is_halted()).then(String::new);
        };
        if state.is_halted() {
            return None;
        }
        if let Some(follow_up) = maybe_handle_mid_run_recruitment(state, &synthesis_output).await {
            let Some(next_output) = follow_up else {
                return (!state.is_halted()).then(String::new);
            };
            if state.is_halted() {
                return None;
            }
            synthesis_output = next_output;
        }
        if wave < MAX_COORDINATOR_REDISPATCH_WAVES
            && try_redispatch_existing_authors(state, &synthesis_output).await
        {
            if state.is_halted() {
                return None;
            }
            continue;
        }
        return Some(strip_leading_done_tag(&synthesis_output));
    }
    Some(String::new())
}

async fn finalize_autonomous_synthesis_and_settle(
    state: &mut AutonomousLoopState,
    plan_summary: &str,
) -> Option<CoordinatorSynthesisDisposition> {
    let final_clean_output = run_coordinator_synthesis_waves(state).await?;
    if state.is_halted() {
        return None;
    }
    let synthesis_disposition = classify_coordinator_synthesis_disposition(&final_clean_output);
    let working_ids = state.ctx.inspect_working_member_ids().await;
    let terminal_disposition = resolve_terminal_swarm_disposition(
        synthesis_disposition,
        state.verification_passed,
        !working_ids.is_empty(),
    );

    if !final_clean_output.is_empty() {
        let non_self_names: BTreeSet<String> = state
            .all_members
            .iter()
            .filter(|m| m.member_id != state.coordinator.member_id)
            .map(|m| m.roster_name.clone())
            .collect();
        let terminal_body =
            neutralize_terminal_board_mentions(&final_clean_output, &non_self_names);
        let _ = state
            .ctx
            .post_board_chunks(
                Some(state.coordinator.member_id),
                terminal_disposition.terminal_board_tag(),
                &terminal_body,
                "\n",
                None,
            )
            .await;
    }

    if terminal_disposition != CoordinatorSynthesisDisposition::Delivered {
        return Some(terminal_disposition);
    }

    let has_authors = state
        .all_members
        .iter()
        .any(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper));
    let seed = if final_clean_output.is_empty() {
        plan_summary
    } else {
        final_clean_output.as_str()
    };
    let settled = state
        .ctx
        .settle_run(has_authors, &state.approved_verifiers, seed)
        .await;
    Some(if settled {
        CoordinatorSynthesisDisposition::Delivered
    } else {
        CoordinatorSynthesisDisposition::HoldUnresolved
    })
}

async fn settle_read_only_coordinator_run(
    ctx: &SwarmDriverContext,
    summary_text: &str,
) -> Option<CoordinatorSynthesisDisposition> {
    if ctx.is_cancelled() {
        return None;
    }
    let disposition = classify_coordinator_synthesis_disposition(summary_text);
    if disposition != CoordinatorSynthesisDisposition::Delivered {
        return Some(disposition);
    }
    let seed = if summary_text.is_empty() {
        ctx.original_prompt.as_str()
    } else {
        summary_text
    };
    let settled = ctx.settle_run(false, &[], seed).await;
    Some(if settled {
        CoordinatorSynthesisDisposition::Delivered
    } else {
        CoordinatorSynthesisDisposition::HoldUnresolved
    })
}
