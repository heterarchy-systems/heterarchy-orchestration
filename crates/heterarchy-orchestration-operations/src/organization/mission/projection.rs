//! Read models of Organization Missions: one Mission with its plan, facts,
//! live performance ledger and immutable dispositions, and the bounded
//! newest-first Mission list of one Team.

use std::collections::BTreeMap;

use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::pg_db::{Connection, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::types::{OrganizationId, OrganizationTeamView};
use super::evaluation::{assignee_performances, effective_response, performance_of};
use super::facts::{PlanFacts, load_plan_facts};
use super::plan::{PlanRow, load_mission, load_plan};
use super::types::{
    EffectiveCandidateResponse, MAX_MISSIONS_PER_READ, MissionCandidateView, MissionCloseReason,
    MissionDispositionKind, MissionDispositionMember, MissionDispositionView, MissionEvidenceView,
    MissionHoldReason, MissionLeaderlessReason, MissionMemberPerformance, MissionMeritOutcome,
    MissionObligationView, MissionPerformance, MissionPerformanceState, MissionPlanState,
    MissionPlanView, MissionState, MissionSubmissionView, MissionVerdict, MissionVerdictView,
    ObligationStatus, OrganizationMissionSummary, OrganizationMissionView,
};
use super::{decode_count, decode_participation, decode_uuid};

const SELECT_DISPOSITIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT disposition_id,sequence,kind,fact_revision,leadership_revision_before,leadership_revision_after,merit_outcome,selected_participation_id,hold_reason,hold_candidate_participation_id,leaderless_reason,revalidated,reason,recorded_at_ms FROM ops_org_mission_dispositions WHERE plan_id=?1 ORDER BY sequence",
)
.as_str();
const SELECT_DISPOSITION_MEMBERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.disposition_id,m.participation_id,m.candidate,m.effective_response,m.substantive_work_evidence_id,m.qualification_evidence_id,m.accepted_weight,m.obligation_weight,m.pending_weight,m.performance_state,m.tied FROM ops_org_mission_disposition_members AS m JOIN ops_org_mission_dispositions AS d ON d.disposition_id=m.disposition_id WHERE d.plan_id=?1 ORDER BY d.sequence,m.participation_id",
)
.as_str();
const LIST_MISSIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.mission_id,m.purpose,m.state,m.close_reason,m.created_at_ms,m.closed_at_ms,p.state,(SELECT d.kind FROM ops_org_mission_dispositions AS d WHERE d.plan_id=p.plan_id ORDER BY d.sequence DESC LIMIT 1),(SELECT d.merit_outcome FROM ops_org_mission_dispositions AS d WHERE d.plan_id=p.plan_id ORDER BY d.sequence DESC LIMIT 1) FROM ops_org_missions AS m LEFT JOIN ops_org_mission_plans AS p ON p.mission_id=m.mission_id WHERE m.organization_id=?1 AND m.team_id=?2 ORDER BY m.created_at_ms DESC,m.mission_id DESC LIMIT ?3",
)
.as_str();

fn optional_participation(
    raw: Option<Vec<u8>>,
) -> Result<Option<WorkspaceParticipationId>, OperationsError> {
    raw.map(decode_participation).transpose()
}

fn optional_uuid(raw: Option<Vec<u8>>) -> Result<Option<Uuid>, OperationsError> {
    raw.map(decode_uuid).transpose()
}

fn flag(value: i64, label: &'static str) -> Result<bool, OperationsError> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(OperationsError::Corrupt(label)),
    }
}

struct RawDisposition {
    disposition_id: Vec<u8>,
    sequence: i64,
    kind: String,
    fact_revision: i64,
    before: i64,
    after: Option<i64>,
    merit: Option<String>,
    selected: Option<Vec<u8>>,
    hold_reason: Option<String>,
    hold_candidate: Option<Vec<u8>>,
    leaderless_reason: Option<String>,
    revalidated: i64,
    reason: Option<String>,
    recorded_at_ms: i64,
}

struct RawMember {
    disposition_id: Vec<u8>,
    participation_id: Vec<u8>,
    candidate: i64,
    effective_response: Option<String>,
    substantive_work: Option<Vec<u8>>,
    qualification: Option<Vec<u8>>,
    accepted: i64,
    obligation: i64,
    pending: i64,
    state: String,
    tied: i64,
}

fn decode_member(raw: RawMember) -> Result<(Uuid, MissionDispositionMember), OperationsError> {
    Ok((
        decode_uuid(raw.disposition_id)?,
        MissionDispositionMember {
            participation_id: decode_participation(raw.participation_id)?,
            candidate: flag(raw.candidate, "organization mission member candidate")?,
            effective_response: raw
                .effective_response
                .as_deref()
                .map(EffectiveCandidateResponse::decode)
                .transpose()?,
            substantive_work_evidence_id: optional_uuid(raw.substantive_work)?,
            qualification_evidence_id: optional_uuid(raw.qualification)?,
            tied: flag(raw.tied, "organization mission member tie")?,
            performance: MissionPerformance {
                accepted_weight: decode_count(raw.accepted, "organization mission weight")?,
                obligation_weight: decode_count(raw.obligation, "organization mission weight")?,
                pending_weight: decode_count(raw.pending, "organization mission weight")?,
                state: MissionPerformanceState::decode(&raw.state)?,
            },
        },
    ))
}

/// Every disposition of a plan in sequence order with its member snapshots.
fn load_dispositions(
    connection: &Connection,
    plan_id: Uuid,
) -> Result<Vec<MissionDispositionView>, OperationsError> {
    let mut statement = connection.prepare(SELECT_DISPOSITION_MEMBERS_SQL)?;
    let raw_members = statement
        .query_map(params![plan_id.as_bytes()], |row| {
            Ok(RawMember {
                disposition_id: row.get(0)?,
                participation_id: row.get(1)?,
                candidate: row.get(2)?,
                effective_response: row.get(3)?,
                substantive_work: row.get(4)?,
                qualification: row.get(5)?,
                accepted: row.get(6)?,
                obligation: row.get(7)?,
                pending: row.get(8)?,
                state: row.get(9)?,
                tied: row.get(10)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut members: BTreeMap<Uuid, Vec<MissionDispositionMember>> = BTreeMap::new();
    for raw in raw_members {
        let (disposition_id, member) = decode_member(raw)?;
        members.entry(disposition_id).or_default().push(member);
    }

    let mut statement = connection.prepare(SELECT_DISPOSITIONS_SQL)?;
    let raw_dispositions = statement
        .query_map(params![plan_id.as_bytes()], |row| {
            Ok(RawDisposition {
                disposition_id: row.get(0)?,
                sequence: row.get(1)?,
                kind: row.get(2)?,
                fact_revision: row.get(3)?,
                before: row.get(4)?,
                after: row.get(5)?,
                merit: row.get(6)?,
                selected: row.get(7)?,
                hold_reason: row.get(8)?,
                hold_candidate: row.get(9)?,
                leaderless_reason: row.get(10)?,
                revalidated: row.get(11)?,
                reason: row.get(12)?,
                recorded_at_ms: row.get(13)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    raw_dispositions
        .into_iter()
        .map(|raw| {
            let disposition_id = decode_uuid(raw.disposition_id)?;
            let members = members.remove(&disposition_id).unwrap_or_default();
            Ok(MissionDispositionView {
                disposition_id,
                sequence: decode_count(raw.sequence, "organization mission disposition sequence")?,
                kind: MissionDispositionKind::decode(&raw.kind)?,
                fact_revision: decode_count(
                    raw.fact_revision,
                    "organization mission fact revision",
                )?,
                leadership_revision_before: decode_count(
                    raw.before,
                    "organization mission leadership revision",
                )?,
                leadership_revision_after: raw
                    .after
                    .map(|after| decode_count(after, "organization mission leadership revision"))
                    .transpose()?,
                merit_outcome: raw
                    .merit
                    .as_deref()
                    .map(MissionMeritOutcome::decode)
                    .transpose()?,
                selected_participation_id: optional_participation(raw.selected)?,
                hold_reason: raw
                    .hold_reason
                    .as_deref()
                    .map(MissionHoldReason::decode)
                    .transpose()?,
                hold_candidate_participation_id: optional_participation(raw.hold_candidate)?,
                leaderless_reason: raw
                    .leaderless_reason
                    .as_deref()
                    .map(MissionLeaderlessReason::decode)
                    .transpose()?,
                tied_candidate_participation_ids: members
                    .iter()
                    .filter(|member| member.tied)
                    .map(|member| member.participation_id)
                    .collect(),
                revalidated: flag(raw.revalidated, "organization mission revalidated")?,
                reason: raw.reason,
                members,
                recorded_at_ms: raw.recorded_at_ms,
            })
        })
        .collect()
}

fn obligations_view(facts: &PlanFacts) -> Vec<MissionObligationView> {
    let t1 = facts.version.t1_cutoff;
    facts
        .obligations
        .iter()
        .map(|obligation| {
            let current = obligation.current_verdict();
            MissionObligationView {
                obligation_id: obligation.obligation_id,
                assignee_participation_id: obligation.assignee_participation_id,
                assignee_profile_id: obligation.assignee_profile_id,
                weight: obligation.weight,
                acceptance_criteria: obligation.acceptance_criteria.clone(),
                due_at_ms: t1,
                status: match current.map(|verdict| verdict.verdict) {
                    None => ObligationStatus::Pending,
                    Some(MissionVerdict::Accepted) => ObligationStatus::Accepted,
                    Some(MissionVerdict::ConfirmedUnfulfilled) => {
                        ObligationStatus::ConfirmedUnfulfilled
                    }
                },
                verdict_sequence: current.map_or(0, |verdict| verdict.sequence),
                submissions: obligation
                    .submissions
                    .iter()
                    .map(|submission| MissionSubmissionView {
                        submission_id: submission.submission_id,
                        summary: submission.summary.clone(),
                        dag_run_id: submission.dag_run_id,
                        submitted_at_ms: submission.submitted_at_ms,
                        late: submission.submitted_at_ms > t1,
                    })
                    .collect(),
                verdicts: obligation
                    .verdicts
                    .iter()
                    .map(|verdict| MissionVerdictView {
                        verdict_id: verdict.verdict_id,
                        sequence: verdict.sequence,
                        verdict: verdict.verdict,
                        submission_id: verdict.submission_id,
                        verifier_participation_id: verdict.verifier_participation_id,
                        verifier_profile_id: verdict.verifier_profile_id,
                        rationale: verdict.rationale.clone(),
                        recorded_at_ms: verdict.recorded_at_ms,
                    })
                    .collect(),
            }
        })
        .collect()
}

fn candidates_view(
    facts: &PlanFacts,
    joined: &BTreeMap<WorkspaceParticipationId, AgentProfileId>,
) -> Vec<MissionCandidateView> {
    facts
        .candidates
        .iter()
        .map(|candidate| {
            let is_joined = joined.contains_key(&candidate.participation_id);
            MissionCandidateView {
                participation_id: candidate.participation_id,
                profile_id: candidate.profile_id,
                joined: is_joined,
                recorded_response: candidate.recorded_response,
                effective_response: effective_response(is_joined, candidate.recorded_response),
                evidence: candidate
                    .evidence
                    .iter()
                    .map(|evidence| MissionEvidenceView {
                        evidence_id: evidence.evidence_id,
                        kind: evidence.kind,
                        summary: evidence.summary.clone(),
                        submission_id: evidence.submission_id,
                        dag_run_id: evidence.dag_run_id,
                        recorded_at_ms: evidence.recorded_at_ms,
                    })
                    .collect(),
            }
        })
        .collect()
}

/// Live performance of the union of plan assignees and joined members.
fn ledger_view(
    facts: &PlanFacts,
    joined: &BTreeMap<WorkspaceParticipationId, AgentProfileId>,
) -> Result<Vec<MissionMemberPerformance>, OperationsError> {
    let performances = assignee_performances(facts)?;
    let mut profiles: BTreeMap<WorkspaceParticipationId, AgentProfileId> = joined.clone();
    for obligation in &facts.obligations {
        profiles
            .entry(obligation.assignee_participation_id)
            .or_insert(obligation.assignee_profile_id);
    }
    Ok(profiles
        .into_iter()
        .map(|(participation_id, profile_id)| MissionMemberPerformance {
            participation_id,
            profile_id,
            joined: joined.contains_key(&participation_id),
            candidate: facts.is_candidate(participation_id),
            performance: performance_of(performances.get(&participation_id).copied().unwrap_or(
                heterarchy_orchestration_policy::performance::PerformanceEvaluation::NotEvaluable,
            )),
        })
        .collect())
}

fn joined_members(
    team: &OrganizationTeamView,
) -> Result<BTreeMap<WorkspaceParticipationId, AgentProfileId>, OperationsError> {
    team.members()
        .iter()
        .map(|member| {
            let profile = member
                .profile_id()
                .ok_or(OperationsError::Corrupt(
                    "organization member without profile",
                ))
                .and_then(|profile| {
                    AgentProfileId::from_uuid(profile)
                        .map_err(|_| OperationsError::Corrupt("organization member profile"))
                })?;
            Ok((member.participation_id(), profile))
        })
        .collect()
}

fn plan_view(
    connection: &Connection,
    plan: PlanRow,
    joined: &BTreeMap<WorkspaceParticipationId, AgentProfileId>,
) -> Result<MissionPlanView, OperationsError> {
    let facts = load_plan_facts(connection, plan)?;
    let ledger = if plan.state == MissionPlanState::Draft {
        Vec::new()
    } else {
        ledger_view(&facts, joined)?
    };
    Ok(MissionPlanView {
        plan_id: plan.plan_id,
        state: plan.state,
        revision: plan.head_revision,
        t0_commit_at_ms: facts.version.t0_commit,
        t1_submission_cutoff_ms: facts.version.t1_cutoff,
        t2_checkpoint_ms: facts.version.t2_checkpoint,
        started_at_ms: plan.started_at_ms,
        fact_revision: plan.fact_revision,
        candidates: candidates_view(&facts, joined),
        obligations: obligations_view(&facts),
        ledger,
        dispositions: load_dispositions(connection, plan.plan_id)?,
    })
}

/// One Mission of `team`; `None` when the Mission is not this Team's.
pub(super) fn mission_view(
    connection: &Connection,
    organization_id: OrganizationId,
    team: &OrganizationTeamView,
    mission_id: Uuid,
) -> Result<Option<OrganizationMissionView>, OperationsError> {
    let team_id = team.team().team_id();
    let Some(mission) = load_mission(connection, organization_id, team_id, mission_id)? else {
        return Ok(None);
    };
    let joined = joined_members(team)?;
    let plan = load_plan(connection, mission_id)?
        .map(|plan| plan_view(connection, plan, &joined))
        .transpose()?;
    Ok(Some(OrganizationMissionView {
        mission_id,
        organization_id,
        team_id,
        purpose: mission.purpose,
        state: mission.state,
        close_reason: mission.close_reason,
        revision: mission.revision,
        created_at_ms: mission.created_at_ms,
        closed_at_ms: mission.closed_at_ms,
        plan,
    }))
}

type RawSummary = (
    Vec<u8>,
    String,
    String,
    Option<String>,
    i64,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<String>,
);

/// The newest [`MAX_MISSIONS_PER_READ`] Missions of one Team.
pub(super) fn list_missions(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Vec<OrganizationMissionSummary>, OperationsError> {
    let limit = i64::try_from(MAX_MISSIONS_PER_READ)
        .map_err(|_| OperationsError::Bounds("organization mission list"))?;
    let mut statement = connection.prepare(LIST_MISSIONS_SQL)?;
    let rows = statement
        .query_map(
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                limit
            ],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                ))
            },
        )?
        .collect::<Result<Vec<RawSummary>, _>>()?;
    drop(statement);
    rows.into_iter()
        .map(
            |(id, purpose, state, close_reason, created, closed, plan_state, kind, merit)| {
                Ok(OrganizationMissionSummary {
                    mission_id: decode_uuid(id)?,
                    purpose,
                    state: MissionState::decode(&state)?,
                    close_reason: close_reason
                        .as_deref()
                        .map(MissionCloseReason::decode)
                        .transpose()?,
                    created_at_ms: created,
                    closed_at_ms: closed,
                    plan_state: plan_state
                        .as_deref()
                        .map(MissionPlanState::decode)
                        .transpose()?,
                    latest_disposition_kind: kind
                        .as_deref()
                        .map(MissionDispositionKind::decode)
                        .transpose()?,
                    merit_outcome: merit
                        .as_deref()
                        .map(MissionMeritOutcome::decode)
                        .transpose()?,
                })
            },
        )
        .collect()
}
