//! `"STAGED_DAG_WAVES"` (both autonomous 3-Wave Coordinator decomposition and
//! manual multi-role ordered waves) and `"MANUAL_ROSTER"` background drivers.

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_operations::SwarmRoleKind;
use heterarchy_orchestration_runtime::swarm_autonomous::{
    CoordinatorSynthesisDisposition, MISSING_DAG_RECRUIT_FOLLOWUP, PlanAutonomousRecruitmentParams,
    classify_verifier_assessment, contains_no_recruitment_needed, plan_autonomous_recruitment,
};
use tokio::task::JoinSet;
use uuid::Uuid;

use super::context::{
    ApprovedVerifierInput, DriverMemberSlot, DriverTurnOutcome, SwarmDriverContext,
};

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

async fn plan_dag_recruitment_with_followup(
    ctx: &SwarmDriverContext,
    coordinator: &DriverMemberSlot,
    raw_coordinator_response: &str,
) -> Option<heterarchy_orchestration_runtime::swarm_autonomous::AutonomousRecruitmentPlan> {
    let available_providers = ctx.available_cli_providers();
    let excluded_models = ctx.effective_excluded_models().await;
    let existing_names = vec![coordinator.roster_name.clone()];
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
        let follow_up = request_missing_dag_recruit_fence(ctx, coordinator).await;
        if ctx.is_cancelled() {
            return None;
        }
        let combined = match follow_up {
            Some(text) => format!("{}\n\n{text}", plan.clean_summary),
            None => raw_coordinator_response.to_owned(),
        };
        plan = run_plan(&combined, true);
    }
    Some(plan)
}

/// Drive Autonomous 3-Wave DAG pipeline:
/// Stage 1 (`@coordinator`) -> recruit Stage 2 workers + Stage 3 verifiers ->
/// parallel Stage 2 workers -> relay reports -> parallel Stage 3 verifiers -> settle.
pub(crate) async fn run_autonomous_dag_waves_lifecycle(
    ctx: SwarmDriverContext,
    coordinator: DriverMemberSlot,
) -> Option<CoordinatorSynthesisDisposition> {
    let turn1 = ctx.dispatch_member_turn(&coordinator).await;
    if turn1.outcome != DriverTurnOutcome::Done || ctx.is_cancelled() {
        return None;
    }

    let plan = plan_dag_recruitment_with_followup(&ctx, &coordinator, &turn1.clean_output).await?;

    if plan.members.is_empty() {
        if !plan.clean_summary.is_empty() && !ctx.is_cancelled() {
            let _ = ctx
                .post_board_chunks(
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
        if ctx.is_standalone() {
            let seed = if plan.clean_summary.is_empty() {
                ctx.original_prompt.as_str()
            } else {
                plan.clean_summary.as_str()
            };
            let settled = ctx.settle_run(false, &[], seed).await;
            return Some(if settled {
                CoordinatorSynthesisDisposition::Delivered
            } else {
                CoordinatorSynthesisDisposition::HoldUnresolved
            });
        }
        return Some(CoordinatorSynthesisDisposition::Delivered);
    }

    let mut all_members = vec![coordinator.clone()];
    let Ok(admitted) = ctx
        .admit_recruited_specs(coordinator.member_id, &plan.members, &mut all_members)
        .await
    else {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    };

    // Post Stage 1 plan summary and individual downstream briefs onto #main.
    let mut plan_lines: Vec<String> = admitted
        .iter()
        .map(|m| {
            format!(
                "{}: {}",
                m.roster_name,
                summarize_single_line_objective(&m.objective)
            )
        })
        .collect();
    if !plan.clean_summary.trim().is_empty() {
        plan_lines.push(String::new());
        plan_lines.push(plan.clean_summary.trim().to_owned());
    }
    let _ = ctx
        .post_board_chunks(
            Some(coordinator.member_id),
            "",
            &plan_lines.join("\n"),
            "\n",
            None,
        )
        .await;

    for member in &admitted {
        if ctx.is_cancelled() {
            return None;
        }
        let header = format!("@{}", member.roster_name);
        let _ = ctx
            .post_board_chunks(
                Some(coordinator.member_id),
                &header,
                &member.objective,
                "\n",
                None,
            )
            .await;
    }

    let worker_wave: Vec<DriverMemberSlot> = admitted
        .iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .cloned()
        .collect();
    let verifier_wave: Vec<DriverMemberSlot> = admitted
        .iter()
        .filter(|m| !matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .cloned()
        .collect();
    let ordered_waves: Vec<Vec<DriverMemberSlot>> = [worker_wave, verifier_wave]
        .into_iter()
        .filter(|w| !w.is_empty())
        .collect();

    run_ordered_waves_and_settle(&ctx, &all_members, ordered_waves, 0, &BTreeSet::new(), true).await
}

/// Drive manual multi-role `"STAGED_DAG_WAVES"` (`COORDINATOR -> WORKER -> VERIFIER`),
/// honoring `start_from_wave_index` and `reused_roster_names`, aborting on complete wave
/// failure, and settling standalone runs.
pub(crate) async fn run_manual_staged_dag_waves(
    ctx: SwarmDriverContext,
    members: Vec<DriverMemberSlot>,
    start_from_wave_index: usize,
    reused_roster_names: &[String],
) -> Option<CoordinatorSynthesisDisposition> {
    let coordinator_wave: Vec<DriverMemberSlot> = members
        .iter()
        .filter(|m| m.role == SwarmRoleKind::Coordinator)
        .cloned()
        .collect();
    let worker_wave: Vec<DriverMemberSlot> = members
        .iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .cloned()
        .collect();
    let verifier_wave: Vec<DriverMemberSlot> = members
        .iter()
        .filter(|m| {
            !matches!(
                m.role,
                SwarmRoleKind::Coordinator | SwarmRoleKind::Worker | SwarmRoleKind::Helper
            )
        })
        .cloned()
        .collect();
    let ordered_waves: Vec<Vec<DriverMemberSlot>> = [coordinator_wave, worker_wave, verifier_wave]
        .into_iter()
        .filter(|w| !w.is_empty())
        .collect();

    let resume_wave_index = start_from_wave_index.min(ordered_waves.len());
    let normalized_reused: BTreeSet<String> = reused_roster_names
        .iter()
        .map(|raw| normalize_roster_key(raw))
        .filter(|name| !name.is_empty())
        .collect();

    run_ordered_waves_and_settle(
        &ctx,
        &members,
        ordered_waves,
        resume_wave_index,
        &normalized_reused,
        true,
    )
    .await
}

/// Drive `"MANUAL_ROSTER"`: dispatch all woken members in parallel (with transient retries)
/// and settle standalone runs when read-only or verified.
pub(crate) async fn run_manual_roster_lifecycle(
    ctx: SwarmDriverContext,
    members: Vec<DriverMemberSlot>,
) -> Option<CoordinatorSynthesisDisposition> {
    if ctx.is_cancelled() || members.is_empty() {
        return None;
    }

    let mut join_set = JoinSet::new();
    for member in members.clone() {
        let ctx = ctx.clone();
        join_set.spawn(async move {
            let turn = ctx.dispatch_member_turn(&member).await;
            (member, turn)
        });
    }

    let mut verifier_outputs: BTreeMap<Uuid, (DriverMemberSlot, String)> = BTreeMap::new();
    let mut completed_count = 0usize;
    while let Some(joined) = join_set.join_next().await {
        if let Ok((member, turn)) = joined
            && turn.outcome == DriverTurnOutcome::Done
        {
            completed_count += 1;
            if member.role == SwarmRoleKind::Verifier {
                verifier_outputs.insert(member.member_id, (member, turn.clean_output));
            }
        }
    }

    if ctx.is_cancelled() {
        return None;
    }
    if completed_count == 0 {
        ctx.abort_run_due_to_failure().await;
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    }

    if !ctx.is_standalone() {
        return Some(CoordinatorSynthesisDisposition::Delivered);
    }

    let worker_names: Vec<String> = members
        .iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .map(|m| m.roster_name.clone())
        .collect();
    let has_authors = !worker_names.is_empty();
    let mut approved = Vec::new();
    for (verifier, clean_text) in verifier_outputs.into_values() {
        let assessment =
            classify_verifier_assessment(&clean_text, &worker_names, &verifier.roster_name);
        if assessment.passed {
            approved.push(ApprovedVerifierInput {
                member_id: verifier.member_id,
                roster_name: verifier.roster_name,
                rationale: assessment.rationale,
            });
        }
    }
    if has_authors && approved.is_empty() {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    }
    let seed = format!(
        "manual:{}",
        members
            .iter()
            .map(|m| m.roster_name.as_str())
            .collect::<Vec<_>>()
            .join(",")
    );
    let settled = ctx.settle_run(has_authors, &approved, &seed).await;
    Some(if settled {
        CoordinatorSynthesisDisposition::Delivered
    } else {
        CoordinatorSynthesisDisposition::HoldUnresolved
    })
}

async fn request_missing_dag_recruit_fence(
    ctx: &SwarmDriverContext,
    coordinator: &DriverMemberSlot,
) -> Option<String> {
    if ctx.is_cancelled() || ctx.max_total_turns <= 2 {
        return None;
    }
    let header = format!("@{}", coordinator.roster_name);
    let _ = ctx
        .post_board_chunks(None, &header, MISSING_DAG_RECRUIT_FOLLOWUP, "\n", None)
        .await;
    let follow_up = ctx.dispatch_member_turn(coordinator).await;
    if follow_up.outcome != DriverTurnOutcome::Done || ctx.is_cancelled() {
        return None;
    }
    let trimmed = follow_up.clean_output.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

async fn dispatch_single_wave(
    ctx: &SwarmDriverContext,
    entries_to_dispatch: Vec<DriverMemberSlot>,
    verifier_mentions: &str,
    relay_author_reports: bool,
    verifier_outputs: &mut BTreeMap<Uuid, (DriverMemberSlot, String)>,
) -> bool {
    let mut join_set = JoinSet::new();
    for member in entries_to_dispatch {
        let ctx = ctx.clone();
        let verifier_header = verifier_mentions.to_owned();
        join_set.spawn(async move {
            let turn = ctx.dispatch_member_turn(&member).await;
            let is_author = matches!(member.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper);
            if relay_author_reports
                && is_author
                && turn.outcome == DriverTurnOutcome::Done
                && !ctx.is_cancelled()
                && !turn.clean_output.is_empty()
            {
                let _ = ctx
                    .post_board_chunks(
                        Some(member.member_id),
                        &verifier_header,
                        &turn.clean_output,
                        "\n",
                        None,
                    )
                    .await;
            }
            (member, turn)
        });
    }

    let mut wave_outcomes = Vec::new();
    while let Some(joined) = join_set.join_next().await {
        if let Ok((member, turn)) = joined {
            wave_outcomes.push(turn.outcome);
            if member.role == SwarmRoleKind::Verifier && turn.outcome == DriverTurnOutcome::Done {
                verifier_outputs.insert(member.member_id, (member, turn.clean_output));
            }
        }
    }

    !wave_outcomes.is_empty()
        && wave_outcomes
            .iter()
            .all(|outcome| *outcome != DriverTurnOutcome::Done)
}

async fn run_ordered_waves_and_settle(
    ctx: &SwarmDriverContext,
    all_members: &[DriverMemberSlot],
    ordered_waves: Vec<Vec<DriverMemberSlot>>,
    resume_wave_index: usize,
    reused_roster_names: &BTreeSet<String>,
    relay_author_reports: bool,
) -> Option<CoordinatorSynthesisDisposition> {
    let verifier_mentions = all_members
        .iter()
        .filter(|m| m.role == SwarmRoleKind::Verifier)
        .map(|m| format!("@{}", m.roster_name))
        .collect::<Vec<_>>()
        .join(" ");

    let mut verifier_outputs: BTreeMap<Uuid, (DriverMemberSlot, String)> = BTreeMap::new();
    let mut aborted = false;

    for (wave_index, wave) in ordered_waves.into_iter().enumerate() {
        if ctx.is_cancelled() {
            return None;
        }
        let entries_to_dispatch: Vec<DriverMemberSlot> = wave
            .into_iter()
            .filter(|member| {
                wave_index >= resume_wave_index
                    && !reused_roster_names.contains(&normalize_roster_key(&member.roster_name))
            })
            .collect();
        if entries_to_dispatch.is_empty() {
            continue;
        }

        let wave_failed_completely = dispatch_single_wave(
            ctx,
            entries_to_dispatch,
            &verifier_mentions,
            relay_author_reports,
            &mut verifier_outputs,
        )
        .await;
        if ctx.is_cancelled() {
            return None;
        }
        if wave_failed_completely {
            aborted = true;
            ctx.abort_run_due_to_failure().await;
            break;
        }
    }

    if aborted {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    }
    if ctx.is_cancelled() {
        return None;
    }
    if !ctx.is_standalone() {
        return Some(CoordinatorSynthesisDisposition::Delivered);
    }

    let worker_names: Vec<String> = all_members
        .iter()
        .filter(|m| matches!(m.role, SwarmRoleKind::Worker | SwarmRoleKind::Helper))
        .map(|m| m.roster_name.clone())
        .collect();
    let mut approved_verifiers = Vec::new();
    for (verifier, clean_text) in verifier_outputs.into_values() {
        let assessment =
            classify_verifier_assessment(&clean_text, &worker_names, &verifier.roster_name);
        if assessment.passed {
            approved_verifiers.push(ApprovedVerifierInput {
                member_id: verifier.member_id,
                roster_name: verifier.roster_name,
                rationale: assessment.rationale,
            });
        }
    }
    let seed = format!(
        "dag:{}",
        all_members
            .iter()
            .map(|m| m.roster_name.as_str())
            .collect::<Vec<_>>()
            .join(",")
    );
    let settled = ctx
        .settle_run(!worker_names.is_empty(), &approved_verifiers, &seed)
        .await;
    Some(if settled {
        CoordinatorSynthesisDisposition::Delivered
    } else {
        CoordinatorSynthesisDisposition::HoldUnresolved
    })
}
