//! Final run-level acceptance gate: after every wave is accepted and before handoff, each
//! Verifier observes every declared criterion under a fresh server token. Only a ledger in
//! which every criterion is combined `MET` proceeds to handoff; `UNMET` re-enters the existing
//! replan path, `UNOBSERVED` is re-asked once, and anything else holds for human review.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use heterarchy_contracts::OrchestrationRunStatus;
use heterarchy_dag_engine::{DagRunLifecycleController, ReplanTransitionOutcome};
use heterarchy_execution_substrate::QuiescenceTracker;
use heterarchy_orchestration_operations::{
    DagRunAcceptanceCriterion, DagRunAcceptanceCriterionSource, DagRunCriterionObservationInput,
    DagRunCriterionStatus, DagRunRoleKind, DeclareDagRunAcceptanceCriteriaCommand,
    RecordDagRunCriterionObservationsCommand, bound_criterion_evidence,
};
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    CoordinatorAcceptanceDirectives, CoordinatorSynthesisDisposition, clamp_utf8_text,
    defuse_event_mentions, extract_mentioned_roster_names, verifier_criterion_reports,
};
use tokio::task::JoinSet;
use uuid::Uuid;

use super::{
    WaveRound, WaveRoundOutcome, commit_graph_handoff_intent, drive_wave_until_accepted,
    escalate_graph_human_review, format_human_review_reason,
};
use crate::current_timestamp_millis;
use crate::dag_run_driver::context::{
    ApprovedVerifierInput, DagRunDriverContext, DriverMemberSlot, DriverTurnOutcome,
};

/// Header of the SYSTEM event that durably carries a captured baseline (recovered on resume).
pub(crate) const BASELINE_EVENT_HEADER: &str = "[baseline]";
const MAX_BASELINE_BYTES: usize = 2_048;

/// Roster view the acceptance gate needs to dispatch Verifiers and fix rounds.
pub(super) struct AcceptanceRoster<'a> {
    pub(super) authors_in_order: Vec<DriverMemberSlot>,
    pub(super) members_by_id: &'a BTreeMap<Uuid, DriverMemberSlot>,
    pub(super) verifiers: &'a [DriverMemberSlot],
    pub(super) verifier_mentions: &'a str,
    pub(super) relay_author_reports: bool,
}

impl<'a> AcceptanceRoster<'a> {
    pub(super) fn new(
        all_members: &[DriverMemberSlot],
        members_by_id: &'a BTreeMap<Uuid, DriverMemberSlot>,
        verifiers: &'a [DriverMemberSlot],
        verifier_mentions: &'a str,
        relay_author_reports: bool,
    ) -> Self {
        Self {
            authors_in_order: all_members
                .iter()
                .filter(|slot| matches!(slot.role, DagRunRoleKind::Worker | DagRunRoleKind::Helper))
                .cloned()
                .collect(),
            members_by_id,
            verifiers,
            verifier_mentions,
            relay_author_reports,
        }
    }
}

/// Handoff inputs accumulated by the wave loop.
pub(super) struct HandoffInputs {
    pub(super) has_authors: bool,
    pub(super) approved_verifiers: Vec<ApprovedVerifierInput>,
    pub(super) dag_revision: u64,
    pub(super) baseline: Option<String>,
}

/// Run the acceptance gate (when the run declared criteria) and then the existing handoff.
pub(super) async fn finish_with_acceptance_gate(
    ctx: &DagRunDriverContext,
    lifecycle: &mut DagRunLifecycleController,
    roster: &AcceptanceRoster<'_>,
    mut handoff: HandoffInputs,
) -> Option<CoordinatorSynthesisDisposition> {
    let criteria = match load_acceptance_criteria(ctx).await {
        Ok(criteria) => criteria,
        Err(reason) => {
            escalate_graph_human_review(ctx, &format!("acceptance criteria unreadable: {reason}"))
                .await;
            return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
        }
    };
    if criteria.is_empty() {
        return commit_handoff(ctx, lifecycle, &handoff).await;
    }
    // A run with criteria but no Verifier cannot observe them: it is held as unverified.
    if roster.verifiers.is_empty() {
        escalate_graph_human_review(
            ctx,
            &format!(
                "run is unverified: no Verifier can observe acceptance criteria {}",
                list_ids(criteria.iter().map(|(id, _)| id.as_str()))
            ),
        )
        .await;
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    }

    let baseline = handoff
        .baseline
        .take()
        .or_else(|| ctx.recovered_baseline.clone());
    let all_ids: Vec<String> = criteria.iter().map(|(id, _)| id.clone()).collect();
    let mut scope = all_ids.clone();
    let mut reask: Option<BTreeMap<Uuid, Vec<String>>> = None;
    let mut reask_available = true;
    let Some(mut used_tokens) = load_used_attempt_tokens(ctx).await else {
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    };

    loop {
        if ctx.is_cancelled() {
            return None;
        }
        let Some(token) = fresh_attempt_token(&used_tokens, new_attempt_token) else {
            escalate_graph_human_review(ctx, "acceptance attempt token generation failed").await;
            return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
        };
        used_tokens.insert(token.clone());
        let request = PassRequest {
            criteria: &criteria,
            scope: &scope,
            token: &token,
            baseline: baseline.as_deref(),
            omitted_by_verifier: reask.as_ref(),
        };
        let pass =
            run_acceptance_pass(ctx, lifecycle.quiescence(), roster.verifiers, &request).await;
        if ctx.is_cancelled() {
            return None;
        }
        let Some(statuses) = settle_pass_ledger(ctx, &token, &pass, &all_ids).await else {
            return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
        };

        let (unmet, unobserved) = classify_statuses(&all_ids, &statuses);

        if unmet.is_empty() && unobserved.is_empty() {
            return commit_handoff(ctx, lifecycle, &handoff).await;
        }

        if !unmet.is_empty() {
            let unmet: Vec<&str> = unmet.iter().map(String::as_str).collect();
            let fix = FixRound {
                criteria: &criteria,
                unmet: &unmet,
                pass: &pass,
            };
            if let Some(stopped) =
                run_acceptance_fix_round(ctx, lifecycle, roster, &fix, &mut handoff).await
            {
                return stopped;
            }
            scope.clone_from(&all_ids);
            reask = None;
            reask_available = true;
            continue;
        }

        if reask_available {
            reask_available = false;
            reask = Some(omitted_by_verifier(roster.verifiers, &pass, &unobserved));
            scope = unobserved;
            continue;
        }
        escalate_graph_human_review(
            ctx,
            &format!(
                "run is unverified: acceptance criteria still UNOBSERVED after re-asking Verifiers: {}",
                list_ids(unobserved.iter().map(String::as_str))
            ),
        )
        .await;
        return Some(CoordinatorSynthesisDisposition::HoldUnresolved);
    }
}

struct FixRound<'a> {
    criteria: &'a [(String, String)],
    unmet: &'a [&'a str],
    pass: &'a PassResult,
}

/// Re-enter the existing replan path for authors named by Verifiers that reported `unmet`.
/// Returns `None` when the fix round was accepted and a new acceptance pass must run, or
/// `Some(disposition)` when the driver must stop.
async fn run_acceptance_fix_round(
    ctx: &DagRunDriverContext,
    lifecycle: &mut DagRunLifecycleController,
    roster: &AcceptanceRoster<'_>,
    fix: &FixRound<'_>,
    handoff: &mut HandoffInputs,
) -> Option<Option<CoordinatorSynthesisDisposition>> {
    let unmet_list = list_ids(fix.unmet.iter().copied());
    let targets = resolve_fix_targets(roster, &fix.pass.unmet_reports);
    if targets.is_empty() {
        escalate_graph_human_review(
            ctx,
            &format!(
                "acceptance criteria UNMET and no Verifier named a responsible author: {unmet_list}"
            ),
        )
        .await;
        return Some(Some(CoordinatorSynthesisDisposition::HoldUnresolved));
    }
    let replan_ordinal = match lifecycle.request_replan().await {
        ReplanTransitionOutcome::ReplanAdmitted { replan_ordinal, .. } => replan_ordinal,
        ReplanTransitionOutcome::EscalatedToHumanReview { reason, .. } => {
            escalate_graph_human_review(
                ctx,
                &format!(
                    "{}; acceptance criteria UNMET: {unmet_list}",
                    format_human_review_reason(reason)
                ),
            )
            .await;
            return Some(Some(CoordinatorSynthesisDisposition::HoldUnresolved));
        }
    };
    handoff.dag_revision = handoff.dag_revision.saturating_add(1);
    ctx.state.dag_run_drivers.set_lifecycle_state(
        ctx.dag_run_id,
        Some(OrchestrationRunStatus::ReplanRequested),
    );
    post_fix_request(ctx, &targets, replan_ordinal, fix).await;
    let node_order: Vec<Uuid> = roster
        .authors_in_order
        .iter()
        .map(|slot| slot.member_id)
        .collect();
    let wave = WaveRound {
        label: "Acceptance fix".to_owned(),
        node_order: &node_order,
        members_by_id: roster.members_by_id,
        reviewers: &[],
        reviewer_mentions: "",
        verifiers: roster.verifiers,
        verifier_mentions: roster.verifier_mentions,
        relay_author_reports: roster.relay_author_reports,
    };
    match drive_wave_until_accepted(ctx, lifecycle, &wave, targets, &mut handoff.dag_revision).await
    {
        WaveRoundOutcome::Accepted { approved_verifiers } => {
            if let Some(approved) = approved_verifiers {
                handoff.approved_verifiers = approved;
            }
            None
        }
        WaveRoundOutcome::Stopped(disposition) => Some(disposition),
    }
}

/// Persist Coordinator-declared criteria (only when the launch request declared none) and
/// report dropped entries. Returns `Some(disposition)` when the driver must stop: criteria the
/// Coordinator declared that cannot be persisted hold the run for human review instead of
/// letting it continue (and possibly settle) without them.
pub(super) async fn apply_coordinator_directives(
    ctx: &DagRunDriverContext,
    directives: &CoordinatorAcceptanceDirectives,
) -> Option<CoordinatorSynthesisDisposition> {
    if !directives.dropped.is_empty() {
        let body = format!(
            "Dropped invalid coordinator acceptance criteria: {}",
            directives.dropped.join("; ")
        );
        let _ = ctx
            .post_event_chunks(
                None,
                "[acceptance]",
                &defuse_event_mentions(&body),
                "\n",
                None,
            )
            .await;
    }
    if directives.criteria.is_empty() {
        return None;
    }
    let declared = match current_timestamp_millis() {
        Ok(declared_at_ms) => {
            let command = DeclareDagRunAcceptanceCriteriaCommand {
                workspace_id: ctx.workspace_id,
                dag_run_id: ctx.dag_run_id,
                source: DagRunAcceptanceCriterionSource::Coordinator,
                criteria: directives.criteria.clone(),
                declared_at_ms,
            };
            match ctx
                .state
                .run_operator_mutation(ctx.principal, move |runtime| {
                    runtime.declare_dag_run_acceptance_criteria(&command)
                })
                .await
            {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(err)) => Err(err.to_string()),
                Err(err) => Err(format!("{err:?}")),
            }
        }
        Err(err) => Err(format!("{err:?}")),
    };
    match declared {
        Ok(()) => None,
        Err(reason) => {
            escalate_graph_human_review(
                ctx,
                &format!(
                    "Coordinator acceptance criteria {} could not be persisted: {reason}",
                    list_ids(
                        directives
                            .criteria
                            .iter()
                            .map(DagRunAcceptanceCriterion::id)
                    )
                ),
            )
            .await;
            Some(CoordinatorSynthesisDisposition::HoldUnresolved)
        }
    }
}

/// Dispatch one Verifier turn that records the current state of the checks the criteria depend
/// on, before any Worker edits. Returns the bounded, mention-defused baseline on success.
pub(super) async fn capture_acceptance_baseline(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    verifier: &DriverMemberSlot,
) -> Option<String> {
    let criteria = load_acceptance_criteria(ctx).await.ok()?;
    if criteria.is_empty() {
        return None;
    }
    let mut body = String::from(
        "[baseline-capture]\nBefore any Worker edits, record the CURRENT state of the checks these acceptance criteria depend on. Do NOT fix or change anything.\n",
    );
    append_criteria_lines(&mut body, &criteria, None);
    body.push_str(
        "For each check, give the command you ran; for each failing test give its exact test id and error signature. Report execution errors and skipped checks explicitly.",
    );
    let header = format!("@{}", verifier.roster_name);
    let _ = ctx
        .post_event_chunks(None, &header, &defuse_event_mentions(&body), "\n", None)
        .await;
    let turn = {
        let _guard = quiescence.track_in_flight_turn();
        ctx.dispatch_member_turn(verifier).await
    };
    if ctx.is_cancelled() {
        return None;
    }
    let output = turn.clean_output.trim();
    if turn.outcome != DriverTurnOutcome::Done || output.is_empty() {
        let _ = ctx
            .post_event_chunks(
                None,
                "[baseline-unavailable]",
                &format!(
                    "Baseline capture by `{}` did not complete ({:?}); continuing without a baseline.",
                    verifier.roster_name, turn.outcome
                ),
                "\n",
                None,
            )
            .await;
        return None;
    }
    let baseline = defuse_event_mentions(&clamp_utf8_text(output, MAX_BASELINE_BYTES));
    let _ = ctx
        .post_event_chunks(None, BASELINE_EVENT_HEADER, &baseline, "\n", None)
        .await;
    Some(baseline)
}

struct PassRequest<'a> {
    criteria: &'a [(String, String)],
    scope: &'a [String],
    token: &'a str,
    baseline: Option<&'a str>,
    omitted_by_verifier: Option<&'a BTreeMap<Uuid, Vec<String>>>,
}

#[derive(Default)]
struct PassResult {
    observations: Vec<DagRunCriterionObservationInput>,
    /// `(verifier, raw output, unmet criterion ids)` for Verifiers that reported unmet.
    unmet_reports: Vec<(DriverMemberSlot, String, Vec<String>)>,
    met_by_verifier: BTreeMap<Uuid, BTreeSet<String>>,
}

async fn commit_handoff(
    ctx: &DagRunDriverContext,
    lifecycle: &DagRunLifecycleController,
    handoff: &HandoffInputs,
) -> Option<CoordinatorSynthesisDisposition> {
    commit_graph_handoff_intent(
        ctx,
        lifecycle,
        handoff.has_authors,
        &handoff.approved_verifiers,
        handoff.dag_revision,
    )
    .await
}

/// Split criterion ids into `(unmet, not yet observed as met or unmet)` in declaration order.
fn classify_statuses(
    all_ids: &[String],
    statuses: &BTreeMap<String, DagRunCriterionStatus>,
) -> (Vec<String>, Vec<String>) {
    let mut unmet = Vec::new();
    let mut unobserved = Vec::new();
    for id in all_ids {
        match statuses.get(id) {
            Some(DagRunCriterionStatus::Met) => {}
            Some(DagRunCriterionStatus::Unmet) => unmet.push(id.clone()),
            Some(DagRunCriterionStatus::Unobserved) | None => unobserved.push(id.clone()),
        }
    }
    (unmet, unobserved)
}

/// Record one pass's observations, read the combined ledger back, and post its summary.
/// Escalates to human review and returns `None` when the ledger cannot be written or read.
async fn settle_pass_ledger(
    ctx: &DagRunDriverContext,
    token: &str,
    pass: &PassResult,
    all_ids: &[String],
) -> Option<BTreeMap<String, DagRunCriterionStatus>> {
    if let Err(reason) = record_observations(ctx, token, pass.observations.clone()).await {
        escalate_graph_human_review(
            ctx,
            &format!("acceptance observations could not be recorded: {reason}"),
        )
        .await;
        return None;
    }
    match load_combined_statuses(ctx).await {
        Ok(statuses) => {
            post_pass_summary(ctx, token, all_ids, &statuses).await;
            Some(statuses)
        }
        Err(reason) => {
            escalate_graph_human_review(ctx, &format!("acceptance ledger unreadable: {reason}"))
                .await;
            None
        }
    }
}

/// For each Verifier, the still-unobserved criteria it did not itself report as met.
fn omitted_by_verifier(
    verifiers: &[DriverMemberSlot],
    pass: &PassResult,
    unobserved: &[String],
) -> BTreeMap<Uuid, Vec<String>> {
    verifiers
        .iter()
        .map(|verifier| {
            let met = pass.met_by_verifier.get(&verifier.member_id);
            let omitted = unobserved
                .iter()
                .filter(|id| !met.is_some_and(|set| set.contains(*id)))
                .cloned()
                .collect();
            (verifier.member_id, omitted)
        })
        .collect()
}

async fn run_acceptance_pass(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    verifiers: &[DriverMemberSlot],
    request: &PassRequest<'_>,
) -> PassResult {
    let mut join_set = JoinSet::new();
    for verifier in verifiers.iter().cloned() {
        let omitted = request
            .omitted_by_verifier
            .and_then(|map| map.get(&verifier.member_id))
            .cloned();
        let body = compose_pass_body(request, omitted.as_deref());
        let ctx = ctx.clone();
        let quiescence = quiescence.clone();
        join_set.spawn(async move {
            let _guard = quiescence.track_in_flight_turn();
            let header = format!("@{}", verifier.roster_name);
            let _ = ctx
                .post_event_chunks(None, &header, &body, "\n", None)
                .await;
            let turn = ctx.dispatch_member_turn(&verifier).await;
            (verifier, turn)
        });
    }

    let mut result = PassResult::default();
    while let Some(joined) = join_set.join_next().await {
        let Ok((verifier, turn)) = joined else {
            continue;
        };
        if turn.outcome != DriverTurnOutcome::Done {
            let evidence = bound_criterion_evidence(&format!(
                "verifier turn did not complete ({:?})",
                turn.outcome
            ));
            for id in request.scope {
                result.observations.push(DagRunCriterionObservationInput {
                    criterion_id: id.clone(),
                    verifier_member_id: verifier.member_id,
                    status: DagRunCriterionStatus::Unobserved,
                    evidence: evidence.clone(),
                });
            }
            continue;
        }
        let reports = verifier_criterion_reports(&turn.clean_output, request.token, request.scope);
        let mut unmet_ids = Vec::new();
        for (id, report) in reports {
            match report.status {
                DagRunCriterionStatus::Met => {
                    result
                        .met_by_verifier
                        .entry(verifier.member_id)
                        .or_default()
                        .insert(id.clone());
                }
                DagRunCriterionStatus::Unmet => unmet_ids.push(id.clone()),
                DagRunCriterionStatus::Unobserved => {}
            }
            result.observations.push(DagRunCriterionObservationInput {
                criterion_id: id,
                verifier_member_id: verifier.member_id,
                status: report.status,
                evidence: report.evidence,
            });
        }
        if !unmet_ids.is_empty() {
            result
                .unmet_reports
                .push((verifier, turn.clean_output, unmet_ids));
        }
    }
    result
}

fn compose_pass_body(request: &PassRequest<'_>, omitted: Option<&[String]>) -> String {
    let token = request.token;
    let mut body = format!("[acceptance-pass #{token}]\nFinal acceptance pass for this run.\n");
    if let Some(omitted) = omitted.filter(|ids| !ids.is_empty()) {
        let _ = writeln!(
            body,
            "Re-ask: your previous answer did not observe {}. Report them now with this new token.",
            list_ids(omitted.iter().map(String::as_str))
        );
    }
    append_criteria_lines(&mut body, request.criteria, Some(request.scope));
    let _ = writeln!(
        body,
        "Check each criterion yourself now by running a command or reading a concrete artifact, then output exactly one line per criterion, each at the start of a line:\n\
         CRITERION <id> #{token}: met | unmet | unobserved - <the command you ran or artifact you read, and what it showed>\n\
         - Producer claims are not verification evidence: Worker reports, plans, and summaries do not count; only what you ran or read in this turn does.\n\
         - Use `unmet` when the check fails and name the responsible worker by roster name with a leading at-sign; use `unobserved` with the reason when you could not check it, including when the only way to check it would be a blind workspace-wide run (`make test`, `make ci`, `cargo test --workspace`, `--all-targets`) that your scoped verification rule forbids."
    );
    if let Some(baseline) = request.baseline {
        let _ = writeln!(
            body,
            "Baseline recorded before any Worker edits:\n{baseline}\n\
             Baseline rule: a failure is exempt ONLY when the baseline lists it and it reproduces with the same test id and the same error signature. A changed failure, missing evidence, skipped coverage, or an execution error is never exempt."
        );
    }
    body
}

fn append_criteria_lines(
    body: &mut String,
    criteria: &[(String, String)],
    scope: Option<&[String]>,
) {
    body.push_str("Acceptance criteria:\n");
    for (id, text) in criteria {
        if scope.is_some_and(|ids| !ids.contains(id)) {
            continue;
        }
        let _ = writeln!(body, "- `{id}`: {}", defuse_event_mentions(text));
    }
}

/// Fix targets are every author a Verifier that reported `unmet` @mentioned anywhere in its
/// output, not only next to the unmet line. Over-targeting costs extra author attempts only;
/// it cannot let an unmet criterion pass, because a fresh full pass follows the fix round.
fn resolve_fix_targets(
    roster: &AcceptanceRoster<'_>,
    unmet_reports: &[(DriverMemberSlot, String, Vec<String>)],
) -> Vec<DriverMemberSlot> {
    let author_names: BTreeSet<String> = roster
        .authors_in_order
        .iter()
        .map(|slot| slot.roster_name.clone())
        .collect();
    let mut named = BTreeSet::new();
    for (verifier, output, _) in unmet_reports {
        named.extend(extract_mentioned_roster_names(
            output,
            &author_names,
            &verifier.roster_name,
        ));
    }
    roster
        .authors_in_order
        .iter()
        .filter(|slot| named.contains(&slot.roster_name))
        .cloned()
        .collect()
}

async fn post_fix_request(
    ctx: &DagRunDriverContext,
    targets: &[DriverMemberSlot],
    replan_ordinal: u32,
    fix: &FixRound<'_>,
) {
    let mentions = targets
        .iter()
        .map(|slot| format!("@{}", slot.roster_name))
        .collect::<Vec<_>>()
        .join(" ");
    let mut body = format!(
        "[acceptance-fix] Acceptance replan #{replan_ordinal}: the final acceptance pass found UNMET criteria. Fix them strictly within your OWNED_FILES while preserving accepted sibling work.\n"
    );
    for (id, text) in fix
        .criteria
        .iter()
        .filter(|(id, _)| fix.unmet.contains(&id.as_str()))
    {
        let _ = writeln!(body, "- `{id}`: {}", defuse_event_mentions(text));
        for observation in fix
            .pass
            .observations
            .iter()
            .filter(|obs| obs.criterion_id == *id && obs.status == DagRunCriterionStatus::Unmet)
        {
            let _ = writeln!(
                body,
                "  Verifier evidence: {}",
                defuse_event_mentions(&observation.evidence)
            );
        }
    }
    let _ = ctx
        .post_event_chunks(None, &mentions, &body, "\n", None)
        .await;
}

async fn post_pass_summary(
    ctx: &DagRunDriverContext,
    token: &str,
    ids: &[String],
    statuses: &BTreeMap<String, DagRunCriterionStatus>,
) {
    let summary = ids
        .iter()
        .map(|id| {
            let status = statuses.get(id).map_or("PENDING", |status| status.as_str());
            format!("`{id}`={status}")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let _ = ctx
        .post_event_chunks(
            None,
            "[acceptance]",
            &format!("Acceptance pass #{token} result: {summary}"),
            " ",
            None,
        )
        .await;
}

async fn load_acceptance_criteria(
    ctx: &DagRunDriverContext,
) -> Result<Vec<(String, String)>, String> {
    let (ws, run_id, principal) = (ctx.workspace_id, ctx.dag_run_id, ctx.principal);
    let loaded = ctx
        .state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.list_dag_run_acceptance_criteria(ws, run_id)
        })
        .await;
    match loaded {
        Ok(Ok(records)) => Ok(records
            .into_iter()
            .map(|record| (record.criterion_id().to_owned(), record.text().to_owned()))
            .collect()),
        Ok(Err(err)) => Err(err.to_string()),
        Err(err) => Err(format!("{err:?}")),
    }
}

async fn load_combined_statuses(
    ctx: &DagRunDriverContext,
) -> Result<BTreeMap<String, DagRunCriterionStatus>, String> {
    let (ws, run_id, principal) = (ctx.workspace_id, ctx.dag_run_id, ctx.principal);
    let loaded = ctx
        .state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.get_dag_run_acceptance_ledger(ws, run_id)
        })
        .await;
    match loaded {
        Ok(Ok(ledger)) => Ok(ledger
            .iter()
            .filter_map(|state| {
                state.latest().map(|verdict| {
                    (
                        state.criterion().criterion_id().to_owned(),
                        verdict.status(),
                    )
                })
            })
            .collect()),
        Ok(Err(err)) => Err(err.to_string()),
        Err(err) => Err(format!("{err:?}")),
    }
}

async fn record_observations(
    ctx: &DagRunDriverContext,
    token: &str,
    observations: Vec<DagRunCriterionObservationInput>,
) -> Result<(), String> {
    if observations.is_empty() {
        return Ok(());
    }
    let recorded_at_ms = current_timestamp_millis().map_err(|err| format!("{err:?}"))?;
    let command = RecordDagRunCriterionObservationsCommand {
        workspace_id: ctx.workspace_id,
        dag_run_id: ctx.dag_run_id,
        attempt_token: token.to_owned(),
        observations,
        recorded_at_ms,
    };
    match ctx
        .state
        .run_operator_mutation(ctx.principal, move |runtime| {
            runtime.record_dag_run_criterion_observations(&command)
        })
        .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(err)) => Err(err.to_string()),
        Err(err) => Err(format!("{err:?}")),
    }
}

/// Every attempt token already recorded for the run. Escalates to human review and returns
/// `None` when the ledger cannot be read.
async fn load_used_attempt_tokens(ctx: &DagRunDriverContext) -> Option<BTreeSet<String>> {
    let (ws, run_id, principal) = (ctx.workspace_id, ctx.dag_run_id, ctx.principal);
    let loaded = ctx
        .state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            runtime.list_dag_run_acceptance_attempt_tokens(ws, run_id)
        })
        .await;
    let reason = match loaded {
        Ok(Ok(tokens)) => return Some(tokens),
        Ok(Err(err)) => err.to_string(),
        Err(err) => format!("{err:?}"),
    };
    escalate_graph_human_review(ctx, &format!("acceptance ledger unreadable: {reason}")).await;
    None
}

/// Draws allowed for one unused token. The token space is 2^24 and a run records at most a few
/// hundred passes, so repeated collisions mean a broken random source and fail closed.
const MAX_ATTEMPT_TOKEN_DRAWS: usize = 8;

/// A token never used before in this run. The newest pass is selected by its token, so a reused
/// token would merge an older pass's observations into the new one.
fn fresh_attempt_token(
    used: &BTreeSet<String>,
    mut draw: impl FnMut() -> Option<String>,
) -> Option<String> {
    (0..MAX_ATTEMPT_TOKEN_DRAWS).find_map(|_| draw().filter(|token| !used.contains(token)))
}

/// Fresh 6-lowercase-hex acceptance attempt token from the OS CSPRNG.
fn new_attempt_token() -> Option<String> {
    let mut bytes = [0_u8; 3];
    getrandom::fill(&mut bytes).ok()?;
    let mut token = String::with_capacity(6);
    for byte in bytes {
        let _ = write!(token, "{byte:02x}");
    }
    Some(token)
}

fn list_ids<'a>(ids: impl Iterator<Item = &'a str>) -> String {
    ids.map(|id| format!("`{id}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attempt_token_is_redrawn_until_unused_within_a_bounded_number_of_draws() {
        let used = BTreeSet::from(["aaaaaa".to_owned()]);
        let mut draws = ["aaaaaa", "bbbbbb"].into_iter();
        assert_eq!(
            fresh_attempt_token(&used, || draws.next().map(str::to_owned)).as_deref(),
            Some("bbbbbb")
        );

        let mut attempts = 0_usize;
        let exhausted = fresh_attempt_token(&used, || {
            attempts += 1;
            Some("aaaaaa".to_owned())
        });
        assert_eq!(exhausted, None);
        assert_eq!(attempts, MAX_ATTEMPT_TOKEN_DRAWS);
    }
}
