//! Dispositions at the decision checkpoint: stored facts mapped onto the pure
//! policy functions `evaluate_performance` and `evaluate_initial_merit`, and
//! the one irreversible effect of this slice, the first merit-selected Team
//! leader, committed together with its disposition or not at all.

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_policy::organization_governance::{
    MeritCandidate, MeritCandidateResponse, MeritComparisonContext, MeritComparisonInput,
    MeritComparisonOutcome, MeritEvidenceReference, MeritHoldReason, MeritLeaderlessReason,
    MeritPerformanceObservation, OrganizationGovernanceError, RevalidatedComparison,
    evaluate_initial_merit, succession::team_may_have_leader,
};
use heterarchy_orchestration_policy::performance::{
    MilestoneEvidence, PerformanceEvaluation, PerformanceMilestone, evaluate_performance,
};
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::params;
use crate::{OperationsError, TeamMemberRecord, WorkspaceParticipationId};

use super::super::types::{
    OrganizationError, OrganizationTeamLeadershipBasis, OrganizationTeamLeadershipState,
};
use super::super::{invariant, time};
use super::facts::{PlanFacts, load_plan_facts};
use super::plan::{PlanRow, close_row, require_started_plan};
use super::types::{
    EffectiveCandidateResponse, EvaluateMissionDisposition, MAX_DISPOSITIONS_PER_PLAN,
    MAX_PLAN_CANDIDATES, MissionCandidateResponse, MissionCloseReason, MissionDispositionKind,
    MissionEvidenceKind, MissionHoldReason, MissionLeaderlessReason, MissionMeritOutcome,
    MissionPerformance, MissionPerformanceState, MissionPlanState, MissionVerdict,
    OrganizationMissionRejection as Rejection, ReplanMission,
};
use super::{MissionContext, decode_count, rejected, require_id};

const EXISTS_DISPOSITION_ID_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_mission_dispositions WHERE disposition_id=?1)",
)
.as_str();
const DISPOSITION_SEQUENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COALESCE(MAX(sequence),0) FROM ops_org_mission_dispositions WHERE plan_id=?1",
)
.as_str();
const INSERT_DISPOSITION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_dispositions(disposition_id,request_id,organization_id,team_id,mission_id,plan_id,plan_revision,sequence,kind,fact_revision,leadership_revision_before,leadership_revision_after,merit_outcome,selected_participation_id,hold_reason,hold_candidate_participation_id,leaderless_reason,revalidated,reason,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20)",
)
.as_str();
const INSERT_MEMBER_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_mission_disposition_members(disposition_id,participation_id,candidate,joined,effective_response,substantive_work_evidence_id,qualification_evidence_id,accepted_weight,obligation_weight,pending_weight,performance_state,tied) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
)
.as_str();
const SELECT_LEADER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='ACTIVE',leader_participation_id=?3,revision=revision+1,basis='MERIT_SELECTED',basis_ref=?4,updated_at_ms=?5 WHERE organization_id=?1 AND team_id=?2 AND state='LEADERLESS' AND basis='CREATED' AND revision=?6",
)
.as_str();
const END_PLAN_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_mission_plans SET state=?2 WHERE plan_id=?1 AND state='STARTED'",
)
.as_str();

/// Per-assignee performance of a plan with cutoff and due time T1: the
/// current verdict maps to `Accepted` at the cited submission's time, to
/// `ConfirmedUnfulfilled`, or, absent, to `Pending`. A late cited submission
/// is refused by the policy and surfaces as corruption, never as accepted
/// weight. This is the single mapping of stored rows onto
/// `evaluate_performance`.
pub(crate) fn assignee_performances(
    facts: &PlanFacts,
) -> Result<BTreeMap<WorkspaceParticipationId, PerformanceEvaluation>, OperationsError> {
    let cutoff = time(facts.version.t1_cutoff)?;
    let mut milestones: BTreeMap<WorkspaceParticipationId, Vec<PerformanceMilestone>> =
        BTreeMap::new();
    for obligation in &facts.obligations {
        let evidence = match obligation.current_verdict() {
            None => MilestoneEvidence::Pending,
            Some(verdict) => match verdict.verdict {
                MissionVerdict::ConfirmedUnfulfilled => MilestoneEvidence::ConfirmedUnfulfilled,
                MissionVerdict::Accepted => {
                    let cited = verdict
                        .submission_id
                        .and_then(|cited| {
                            obligation
                                .submissions
                                .iter()
                                .find(|submission| submission.submission_id == cited)
                        })
                        .ok_or(OperationsError::Corrupt(
                            "organization mission accepted verdict citation",
                        ))?;
                    MilestoneEvidence::Accepted {
                        submitted_at_ms: time(cited.submitted_at_ms)?,
                    }
                }
            },
        };
        let milestone = PerformanceMilestone::new(
            obligation.obligation_id.as_u128(),
            obligation.weight,
            cutoff,
            evidence,
        )
        .map_err(|_| OperationsError::Corrupt("organization mission performance milestone"))?;
        milestones
            .entry(obligation.assignee_participation_id)
            .or_default()
            .push(milestone);
    }
    milestones
        .into_iter()
        .map(|(assignee, items)| {
            evaluate_performance(cutoff, &items)
                .map(|evaluation| (assignee, evaluation))
                .map_err(|_| OperationsError::Corrupt("organization mission performance"))
        })
        .collect()
}

/// Wire/storage totals of one policy evaluation.
pub(super) const fn performance_of(evaluation: PerformanceEvaluation) -> MissionPerformance {
    match evaluation {
        PerformanceEvaluation::NotEvaluable => MissionPerformance {
            accepted_weight: 0,
            obligation_weight: 0,
            pending_weight: 0,
            state: MissionPerformanceState::NotEvaluable,
        },
        PerformanceEvaluation::Pending {
            totals,
            pending_weight,
        } => MissionPerformance {
            accepted_weight: totals.accepted_weight(),
            obligation_weight: totals.obligation_weight(),
            pending_weight,
            state: MissionPerformanceState::Pending,
        },
        PerformanceEvaluation::Final(totals) => MissionPerformance {
            accepted_weight: totals.accepted_weight(),
            obligation_weight: totals.obligation_weight(),
            pending_weight: 0,
            state: MissionPerformanceState::Final,
        },
    }
}

/// `Unavailable` once the candidate is no longer JOINED, regardless of what
/// was recorded; otherwise the latest recorded response.
pub(super) const fn effective_response(
    joined: bool,
    recorded: Option<MissionCandidateResponse>,
) -> EffectiveCandidateResponse {
    if !joined {
        return EffectiveCandidateResponse::Unavailable;
    }
    match recorded {
        Some(MissionCandidateResponse::Accepted) => EffectiveCandidateResponse::Accepted,
        Some(MissionCandidateResponse::Declined) => EffectiveCandidateResponse::Declined,
        Some(MissionCandidateResponse::Unavailable) => EffectiveCandidateResponse::Unavailable,
        None => EffectiveCandidateResponse::NoResponse,
    }
}

const fn merit_response(response: EffectiveCandidateResponse) -> MeritCandidateResponse {
    match response {
        EffectiveCandidateResponse::Accepted => MeritCandidateResponse::Accepted,
        EffectiveCandidateResponse::Declined => MeritCandidateResponse::Declined,
        EffectiveCandidateResponse::Unavailable => MeritCandidateResponse::Unavailable,
        EffectiveCandidateResponse::NoResponse => MeritCandidateResponse::NoResponse,
    }
}

pub(super) fn validate_evaluate(
    evaluate: &EvaluateMissionDisposition,
) -> Result<(), OrganizationError> {
    require_id(evaluate.disposition_id, "disposition identity")?;
    if evaluate.expected_fact_revision == 0 {
        return Err(OrganizationError::InvalidInput("expected fact revision"));
    }
    if evaluate.expected_leadership_revision == 0 {
        return Err(OrganizationError::InvalidInput(
            "expected leadership revision",
        ));
    }
    if let Some(ids) = &evaluate.revalidated_eligible_candidate_ids {
        let unique: BTreeSet<_> = ids.iter().collect();
        if ids.len() > MAX_PLAN_CANDIDATES || unique.len() != ids.len() {
            return Err(OrganizationError::InvalidInput(
                "revalidated eligible candidates",
            ));
        }
    }
    Ok(())
}

/// What one evaluation records.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Outcome {
    kind: MissionDispositionKind,
    merit: Option<MissionMeritOutcome>,
    selected: Option<WorkspaceParticipationId>,
    hold_reason: Option<MissionHoldReason>,
    hold_candidate: Option<WorkspaceParticipationId>,
    leaderless_reason: Option<MissionLeaderlessReason>,
    tied: BTreeSet<WorkspaceParticipationId>,
    revalidated: bool,
}

impl Outcome {
    const fn without_merit(kind: MissionDispositionKind) -> Self {
        Self {
            kind,
            merit: None,
            selected: None,
            hold_reason: None,
            hold_candidate: None,
            leaderless_reason: None,
            tied: BTreeSet::new(),
            revalidated: false,
        }
    }
}

/// Map a policy candidate identity back onto a plan candidate.
fn plan_candidate(
    facts: &PlanFacts,
    candidate_id: u128,
) -> Result<WorkspaceParticipationId, OperationsError> {
    let participation = WorkspaceParticipationId::from_uuid(Uuid::from_u128(candidate_id))
        .map_err(|_| OperationsError::Corrupt("organization mission merit candidate"))?;
    if facts.is_candidate(participation) {
        Ok(participation)
    } else {
        Err(OperationsError::Corrupt(
            "organization mission merit candidate",
        ))
    }
}

fn hold_outcome(
    facts: &PlanFacts,
    reason: MeritHoldReason,
    revalidated: bool,
) -> Result<Outcome, OperationsError> {
    let (hold_reason, candidate) = match reason {
        MeritHoldReason::RevalidationRequired => (MissionHoldReason::RevalidationRequired, None),
        MeritHoldReason::MissingSubstantiveWorkEvidence { candidate_id } => (
            MissionHoldReason::MissingSubstantiveWorkEvidence,
            Some(candidate_id),
        ),
        MeritHoldReason::MissingQualificationEvidence { candidate_id } => (
            MissionHoldReason::MissingQualificationEvidence,
            Some(candidate_id),
        ),
        MeritHoldReason::MissingPerformanceEvaluation { candidate_id } => (
            MissionHoldReason::MissingPerformanceEvaluation,
            Some(candidate_id),
        ),
        MeritHoldReason::PerformanceNotFinal { candidate_id } => {
            (MissionHoldReason::PerformanceNotFinal, Some(candidate_id))
        }
        MeritHoldReason::TopCandidateUnavailable { candidate_id } => (
            MissionHoldReason::TopCandidateUnavailable,
            Some(candidate_id),
        ),
        MeritHoldReason::TopCandidateNoResponse { candidate_id } => (
            MissionHoldReason::TopCandidateNoResponse,
            Some(candidate_id),
        ),
    };
    Ok(Outcome {
        merit: Some(MissionMeritOutcome::Hold),
        hold_reason: Some(hold_reason),
        hold_candidate: candidate
            .map(|candidate_id| plan_candidate(facts, candidate_id))
            .transpose()?,
        revalidated,
        ..Outcome::without_merit(MissionDispositionKind::Hold)
    })
}

/// Build the frozen merit input from the stored facts and run the policy.
/// Only the revalidation-set mismatch is a client error; any other
/// constructor rejection is an invariant breach.
fn merit_outcome(
    context: &MissionContext<'_, '_>,
    facts: &PlanFacts,
    performances: &BTreeMap<WorkspaceParticipationId, PerformanceEvaluation>,
    joined: &BTreeSet<WorkspaceParticipationId>,
    revalidated_ids: Option<&[WorkspaceParticipationId]>,
) -> Result<Outcome, OrganizationError> {
    let plan_id = facts.plan.plan_id.as_u128();
    let comparison = MeritComparisonContext::new(
        plan_id,
        facts.plan.fact_revision,
        context.organization_id.into_uuid().as_u128(),
        context.team_id().as_u128(),
        context.mission_id.as_u128(),
        plan_id,
        facts.plan.head_revision,
    )
    .map_err(invariant("organization mission merit context"))?;
    let mut candidates = Vec::with_capacity(facts.candidates.len());
    for candidate in &facts.candidates {
        let id = candidate.participation_id.into_uuid().as_u128();
        let reference = |kind| {
            candidate
                .first_evidence(kind)
                .map(|evidence| {
                    MeritEvidenceReference::new(comparison, id, evidence.evidence_id.as_u128())
                })
                .transpose()
                .map_err(invariant("organization mission merit evidence"))
        };
        let performance = performances
            .get(&candidate.participation_id)
            .map(|evaluation| MeritPerformanceObservation::new(comparison, id, *evaluation))
            .transpose()
            .map_err(invariant("organization mission merit performance"))?;
        candidates.push(
            MeritCandidate::new(
                id,
                merit_response(effective_response(
                    joined.contains(&candidate.participation_id),
                    candidate.recorded_response,
                )),
                reference(MissionEvidenceKind::SubstantiveWork)?,
                reference(MissionEvidenceKind::Qualification)?,
                performance,
            )
            .map_err(invariant("organization mission merit candidate"))?,
        );
    }
    let revalidation = revalidated_ids
        .map(|ids| {
            RevalidatedComparison::new(
                comparison,
                ids.iter().map(|id| id.into_uuid().as_u128()).collect(),
            )
        })
        .transpose()
        .map_err(invariant("organization mission merit revalidation"))?;
    let revalidated = revalidation.is_some();
    let input = MeritComparisonInput::new(comparison, candidates, revalidation).map_err(
        |error| match error {
            OrganizationGovernanceError::RevalidatedCandidateSetMismatch => {
                rejected(Rejection::RevalidationSetMismatch)
            }
            _ => OperationsError::Corrupt("organization mission merit input").into(),
        },
    )?;
    let decision = evaluate_initial_merit(&input);
    if decision.context() != comparison {
        return Err(OperationsError::Corrupt("organization mission merit decision").into());
    }
    Ok(match decision.outcome() {
        MeritComparisonOutcome::Selected { candidate_id } => Outcome {
            merit: Some(MissionMeritOutcome::Selected),
            selected: Some(plan_candidate(facts, *candidate_id)?),
            revalidated,
            ..Outcome::without_merit(MissionDispositionKind::Decided)
        },
        MeritComparisonOutcome::Leaderless(MeritLeaderlessReason::NoEligibleCandidate) => Outcome {
            merit: Some(MissionMeritOutcome::Leaderless),
            leaderless_reason: Some(MissionLeaderlessReason::NoEligibleCandidate),
            revalidated,
            ..Outcome::without_merit(MissionDispositionKind::Decided)
        },
        MeritComparisonOutcome::Leaderless(MeritLeaderlessReason::ExactTie { candidate_ids }) => {
            Outcome {
                merit: Some(MissionMeritOutcome::Leaderless),
                leaderless_reason: Some(MissionLeaderlessReason::ExactTie),
                tied: candidate_ids
                    .iter()
                    .map(|candidate_id| plan_candidate(facts, *candidate_id))
                    .collect::<Result<_, _>>()?,
                revalidated,
                ..Outcome::without_merit(MissionDispositionKind::Decided)
            }
        }
        MeritComparisonOutcome::Hold(reason) => hold_outcome(facts, *reason, revalidated)?,
    })
}

/// Common checks of both disposition commands: identity, checkpoint, fact
/// revision and the per-plan bound. Returns the next sequence.
fn check_disposition(
    context: &MissionContext<'_, '_>,
    plan: &PlanRow,
    t2_checkpoint_ms: i64,
    disposition_id: Uuid,
    expected_fact_revision: u64,
) -> Result<u64, OrganizationError> {
    let used: bool = context.tx.query_row(
        EXISTS_DISPOSITION_ID_SQL,
        params![disposition_id.as_bytes()],
        |row| row.get(0),
    )?;
    if used {
        return Err(rejected(Rejection::IdentityConflict));
    }
    if context.now_ms < t2_checkpoint_ms {
        return Err(rejected(Rejection::CheckpointNotReached));
    }
    if expected_fact_revision != plan.fact_revision {
        return Err(rejected(Rejection::StaleFactRevision));
    }
    let current: i64 = context.tx.query_row(
        DISPOSITION_SEQUENCE_SQL,
        params![plan.plan_id.as_bytes()],
        |row| row.get(0),
    )?;
    let current = decode_count(current, "organization mission disposition sequence")?;
    if usize::try_from(current).unwrap_or(usize::MAX) >= MAX_DISPOSITIONS_PER_PLAN {
        return Err(rejected(Rejection::RecordLimitReached));
    }
    Ok(current.saturating_add(1))
}

/// The last disposition slot of a plan is reserved for a terminal outcome,
/// so repeated holds or reviews can never block `DECIDED` or `REPLAN`.
fn reserve_terminal_slot(
    kind: MissionDispositionKind,
    sequence: u64,
) -> Result<(), OrganizationError> {
    let terminal = matches!(
        kind,
        MissionDispositionKind::Decided | MissionDispositionKind::Replan
    );
    if !terminal && usize::try_from(sequence).unwrap_or(usize::MAX) >= MAX_DISPOSITIONS_PER_PLAN {
        return Err(rejected(Rejection::RecordLimitReached));
    }
    Ok(())
}

struct DispositionRow<'a> {
    disposition_id: Uuid,
    plan: &'a PlanRow,
    sequence: u64,
    outcome: &'a Outcome,
    leadership_revision_before: u64,
    reason: Option<&'a str>,
}

fn insert_disposition(
    context: &MissionContext<'_, '_>,
    row: &DispositionRow<'_>,
) -> Result<(), OrganizationError> {
    let outcome = row.outcome;
    let after = outcome
        .selected
        .map(|_| {
            row.leadership_revision_before
                .checked_add(1)
                .ok_or(OperationsError::Bounds(
                    "organization team leadership revision",
                ))
                .and_then(signed)
        })
        .transpose()?;
    context.tx.execute(
        INSERT_DISPOSITION_SQL,
        params![
            row.disposition_id.as_bytes(),
            context.request_id.as_bytes(),
            context.organization_id.into_uuid().as_bytes(),
            context.team_id().as_bytes(),
            context.mission_id.as_bytes(),
            row.plan.plan_id.as_bytes(),
            signed(row.plan.head_revision)?,
            signed(row.sequence)?,
            outcome.kind.as_str(),
            signed(row.plan.fact_revision)?,
            signed(row.leadership_revision_before)?,
            after,
            outcome.merit.map(MissionMeritOutcome::as_str),
            outcome
                .selected
                .map(|selected| selected.into_uuid().into_bytes()),
            outcome.hold_reason.map(MissionHoldReason::as_str),
            outcome
                .hold_candidate
                .map(|candidate| candidate.into_uuid().into_bytes()),
            outcome
                .leaderless_reason
                .map(MissionLeaderlessReason::as_str),
            i64::from(outcome.revalidated),
            row.reason,
            context.now_ms,
        ],
    )?;
    Ok(())
}

/// Snapshot every plan assignee and every currently joined member.
fn insert_members(
    context: &MissionContext<'_, '_>,
    disposition_id: Uuid,
    facts: &PlanFacts,
    performances: &BTreeMap<WorkspaceParticipationId, PerformanceEvaluation>,
    joined: &BTreeSet<WorkspaceParticipationId>,
    tied: &BTreeSet<WorkspaceParticipationId>,
) -> Result<(), OrganizationError> {
    let members: BTreeSet<_> = performances.keys().chain(joined.iter()).copied().collect();
    for participation in members {
        let is_joined = joined.contains(&participation);
        let candidate = facts
            .candidates
            .iter()
            .find(|candidate| candidate.participation_id == participation);
        let performance = performance_of(
            performances
                .get(&participation)
                .copied()
                .unwrap_or(PerformanceEvaluation::NotEvaluable),
        );
        let evidence = |kind| {
            candidate
                .and_then(|candidate| candidate.first_evidence(kind))
                .map(|evidence| evidence.evidence_id.into_bytes())
        };
        context.tx.execute(
            INSERT_MEMBER_SQL,
            params![
                disposition_id.as_bytes(),
                participation.into_uuid().as_bytes(),
                i64::from(candidate.is_some()),
                i64::from(is_joined),
                candidate.map(|candidate| {
                    effective_response(is_joined, candidate.recorded_response).as_str()
                }),
                evidence(MissionEvidenceKind::SubstantiveWork),
                evidence(MissionEvidenceKind::Qualification),
                signed(performance.accepted_weight)?,
                signed(performance.obligation_weight)?,
                signed(performance.pending_weight)?,
                performance.state.as_str(),
                i64::from(tied.contains(&participation)),
            ],
        )?;
    }
    Ok(())
}

/// End the plan with its terminal disposition and close the Mission.
fn end_plan(
    context: &MissionContext<'_, '_>,
    plan: &PlanRow,
    state: MissionPlanState,
    reason: MissionCloseReason,
) -> Result<(), OrganizationError> {
    if context.tx.execute(
        END_PLAN_SQL,
        params![plan.plan_id.as_bytes(), state.as_str()],
    )? != 1
    {
        return Err(OperationsError::Corrupt("organization mission plan end").into());
    }
    close_row(context, reason)
}

pub(super) fn evaluate_disposition(
    context: &MissionContext<'_, '_>,
    evaluate: &EvaluateMissionDisposition,
) -> Result<u64, OrganizationError> {
    let (plan, version) = require_started_plan(context)?;
    let sequence = check_disposition(
        context,
        &plan,
        version.t2_checkpoint,
        evaluate.disposition_id,
        evaluate.expected_fact_revision,
    )?;
    let leadership = *context.team.leadership();
    if evaluate.expected_leadership_revision != leadership.revision() {
        return Err(rejected(Rejection::StaleLeadershipRevision));
    }
    let facts = load_plan_facts(context.tx, plan)?;
    let performances = assignee_performances(&facts)?;
    let joined: BTreeSet<_> = context
        .team
        .members()
        .iter()
        .map(TeamMemberRecord::participation_id)
        .collect();
    let outcome = if facts
        .obligations
        .iter()
        .any(|obligation| obligation.current_verdict().is_none())
    {
        Outcome::without_merit(MissionDispositionKind::PendingReview)
    } else if facts.candidates.is_empty() {
        Outcome::without_merit(MissionDispositionKind::Decided)
    } else {
        if leadership.state() != OrganizationTeamLeadershipState::Leaderless
            || leadership.basis() != OrganizationTeamLeadershipBasis::Created
        {
            return Err(rejected(Rejection::InitialMeritNotApplicable));
        }
        if team_may_have_leader(u64::try_from(joined.len()).unwrap_or(u64::MAX)) {
            merit_outcome(
                context,
                &facts,
                &performances,
                &joined,
                evaluate.revalidated_eligible_candidate_ids.as_deref(),
            )?
        } else {
            // Below the leader line no first leader is seated: the plan is
            // decided without a merit outcome and the Team stays LEADERLESS
            // (basis CREATED) under the Orchestrator.
            Outcome::without_merit(MissionDispositionKind::Decided)
        }
    };
    reserve_terminal_slot(outcome.kind, sequence)?;
    insert_disposition(
        context,
        &DispositionRow {
            disposition_id: evaluate.disposition_id,
            plan: &plan,
            sequence,
            outcome: &outcome,
            leadership_revision_before: leadership.revision(),
            reason: None,
        },
    )?;
    insert_members(
        context,
        evaluate.disposition_id,
        &facts,
        &performances,
        &joined,
        &outcome.tied,
    )?;
    if let Some(selected) = outcome.selected {
        let seated = context.tx.execute(
            SELECT_LEADER_SQL,
            params![
                context.organization_id.into_uuid().as_bytes(),
                context.team_id().as_bytes(),
                selected.into_uuid().as_bytes(),
                evaluate.disposition_id.as_bytes(),
                context.now_ms,
                signed(leadership.revision())?,
            ],
        )?;
        if seated != 1 {
            return Err(rejected(Rejection::StaleLeadershipRevision));
        }
    }
    if outcome.kind == MissionDispositionKind::Decided {
        end_plan(
            context,
            &plan,
            MissionPlanState::Decided,
            MissionCloseReason::PlanDecided,
        )?;
    }
    Ok(sequence)
}

pub(super) fn replan(
    context: &MissionContext<'_, '_>,
    replan: &ReplanMission,
) -> Result<u64, OrganizationError> {
    let (plan, version) = require_started_plan(context)?;
    let sequence = check_disposition(
        context,
        &plan,
        version.t2_checkpoint,
        replan.disposition_id,
        replan.expected_fact_revision,
    )?;
    insert_disposition(
        context,
        &DispositionRow {
            disposition_id: replan.disposition_id,
            plan: &plan,
            sequence,
            outcome: &Outcome::without_merit(MissionDispositionKind::Replan),
            leadership_revision_before: context.team.leadership().revision(),
            reason: Some(replan.reason.as_str()),
        },
    )?;
    end_plan(
        context,
        &plan,
        MissionPlanState::Replanned,
        MissionCloseReason::PlanReplanned,
    )?;
    Ok(sequence)
}
