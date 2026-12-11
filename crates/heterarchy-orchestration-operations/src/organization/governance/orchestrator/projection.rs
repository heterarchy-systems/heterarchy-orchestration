//! Read models of the Orchestrator's replacement, each from reads in the
//! caller's transaction: the seat, the policy for the current leaders, the
//! PENDING signals with typed facts, the current replacement, the OPEN
//! vote, round and decision, and the closed history.

use heterarchy_orchestration_policy::organization_governance::orchestrator::orchestrator_thresholds;
use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Row, params};

use super::super::super::invariant;
use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::OrganizationId;
use super::super::projection::{count, flag, optional_participation};
use super::super::recall::projection::{
    ballot_acts, exclusions, list, opinions, optional_uuid, participant,
};
use super::super::recall::{RecallActKind, RecallOrigin, RecallPhase, RecallVoidCause};
use super::super::succession::decide::counted_statement;
use super::super::succession::projection::{decode_judgment, decode_statement, decode_turn, rows};
use super::super::succession::{
    DisqualifiedReason, OwnerDecisionState, SelectionOutcome, SelectionPhase, SelectionState,
    StatementState, SuccessorStatementView,
};
use super::super::types::{MotionParticipant, MotionState, MotionTally};
use super::seat::{self, Seat};
use super::selection::{candidacy, disqualified, failed_rounds, ran_silent, verifier_pool};
use super::types::{
    AppointmentCandidate, ElectorStanding, ElectorView, EndedSeatView, FixedRole,
    MAX_ORCHESTRATOR_HISTORY, MemberEligibility, MemberResult, MistakeFact,
    OrchestratorAppointmentFacts, OrchestratorDecisionCause, OrchestratorDecisionKind,
    OrchestratorDecisionSummary, OrchestratorDecisionView, OrchestratorHistory,
    OrchestratorLeaderView, OrchestratorMotionOutcome, OrchestratorMotionSummary,
    OrchestratorMotionView, OrchestratorNotSelectedReason, OrchestratorPolicyView,
    OrchestratorProceedingsView, OrchestratorResolution, OrchestratorReviewFacts,
    OrchestratorSeatView, OrchestratorSelectionMember, OrchestratorSelectionSummary,
    OrchestratorSelectionView, OrchestratorSignalCloseReason, OrchestratorSignalFacts,
    OrchestratorSignalKind, OrchestratorSignalState, OrchestratorSignalView,
    OrchestratorStalledFacts, OrchestratorStanding, OrchestratorVoidReason,
    OrganizationOrchestratorGovernance, PoorDirectResultFacts, ReplacementCauseKind,
    ReplacementClosedByKind, ReplacementState, ReplacementView, SeatBasis, StoredPoorDirectResult,
    StoredStandingLost, VerifierMistakeView, optional_label,
};

const LABEL: &str = "organization orchestrator projection";

const SIGNAL_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT signal_id,kind,grounds_key,seat_revision,orchestrator_participation_id,facts_json,detected_at_ms,state,motion_id,decision_id,close_reason,retry_after_ms,closed_at_ms,organization_id FROM ops_org_orchestrator_signals WHERE signal_id=?1",
)
.as_str();
const PENDING_SIGNALS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT signal_id,kind,grounds_key,seat_revision,orchestrator_participation_id,facts_json,detected_at_ms,state,motion_id,decision_id,close_reason,retry_after_ms,closed_at_ms,organization_id FROM ops_org_orchestrator_signals WHERE organization_id=?1 AND state='PENDING' ORDER BY detected_at_ms,signal_id",
)
.as_str();
const PROFILE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT agent_profile_id FROM ops_workspace_participations WHERE workspace_id=?1 AND participation_id=?2",
)
.as_str();
const MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.seat_revision,m.subject_participation_id,p.agent_profile_id,m.state,m.opened_at_ms,m.closed_at_ms,m.electorate_count,m.required_quorum,m.minimum_yes_votes,m.outcome,m.void_reason,m.yes_count,m.no_count,m.abstain_count,m.absent_count FROM ops_org_orchestrator_motions AS m JOIN ops_workspace_participations AS p ON p.workspace_id=m.organization_id AND p.participation_id=m.subject_participation_id WHERE m.organization_id=?1 AND m.motion_id=?2",
)
.as_str();
const ELECTORATE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,p.agent_profile_id,e.team_id,ot.name,e.leadership_revision_at_open,e.standing,CASE WHEN EXISTS(SELECT 1 FROM ops_org_team_leadership AS l WHERE l.organization_id=e.organization_id AND l.team_id=e.team_id AND l.state='ACTIVE' AND l.revision=e.leadership_revision_at_open AND l.leader_participation_id=e.participation_id) THEN 1 ELSE 0 END FROM ops_org_orchestrator_electorate AS e JOIN ops_workspace_participations AS p ON p.workspace_id=e.organization_id AND p.participation_id=e.participation_id LEFT JOIN ops_teams AS ot ON ot.workspace_id=e.organization_id AND ot.team_id=e.team_id WHERE e.motion_id=?1 ORDER BY e.participation_id",
)
.as_str();
const PROCEEDINGS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT origin,signal_id,owner_grounds,phase,opinions_deadline_ms,ballots_deadline_ms,ballots_started_at_ms,void_cause FROM ops_org_proceedings WHERE subject_id=?1 AND scope='ORCHESTRATOR'",
)
.as_str();
const MOTION_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,state,engine,model,run_id,failure_code,created_at_ms,finished_at_ms,release_count,last_release_code,last_released_at_ms FROM ops_org_governance_turns WHERE selection_id IS NULL AND motion_id IS NULL AND subject_id=?1 AND subject_kind IN('ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT') ORDER BY created_at_ms,turn_id",
)
.as_str();
const SELECTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.replacement_id,s.seat_revision,s.round,s.state,s.phase,s.verifier_participation_id,vp.agent_profile_id,s.opened_at_ms,s.statements_deadline_ms,s.verification_deadline_ms,s.verification_started_at_ms,s.closed_at_ms,s.outcome,s.not_selected_reason,s.void_reason,s.selected_participation_id,sp.agent_profile_id,s.counts_as_failed_round FROM ops_org_orchestrator_selections AS s LEFT JOIN ops_workspace_participations AS vp ON vp.workspace_id=s.organization_id AND vp.participation_id=s.verifier_participation_id LEFT JOIN ops_workspace_participations AS sp ON sp.workspace_id=s.organization_id AND sp.participation_id=s.selected_participation_id WHERE s.organization_id=?1 AND s.selection_id=?2",
)
.as_str();
const MEMBERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT sm.participation_id,p.agent_profile_id,sm.team_id,ot.name,sm.leadership_revision_at_open,sm.joined_at_ms,sm.accepted_count,sm.high_difficulty_accepted_count,sm.accepted_weight,sm.assigned_weight,sm.disqualified_reason,sm.eligibility,sm.fixed_role,sm.may_verify,sm.result,sm.rank,sm.tied,sm.selected,st.state,sg.state FROM ops_org_orchestrator_selection_members AS sm JOIN ops_workspace_participations AS p ON p.workspace_id=sm.organization_id AND p.participation_id=sm.participation_id LEFT JOIN ops_teams AS ot ON ot.workspace_id=sm.organization_id AND ot.team_id=sm.team_id LEFT JOIN ops_org_orchestrator_statements AS st ON st.selection_id=sm.selection_id AND st.participation_id=sm.participation_id LEFT JOIN ops_org_governance_turns AS sg ON sg.turn_id=st.turn_id WHERE sm.selection_id=?1 ORDER BY sm.participation_id",
)
.as_str();
const STATEMENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT st.turn_id,st.participation_id,p.agent_profile_id,st.state,st.invalid_reason,st.decline_reason,st.goal,st.plan,st.risks,st.handover,st.citations,st.recorded_at_ms FROM ops_org_orchestrator_statements AS st JOIN ops_workspace_participations AS p ON p.workspace_id=st.organization_id AND p.participation_id=st.participation_id WHERE st.selection_id=?1 ORDER BY st.participation_id",
)
.as_str();
const STATEMENT_BY_TURN_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT st.turn_id,st.participation_id,p.agent_profile_id,st.state,st.invalid_reason,st.decline_reason,st.goal,st.plan,st.risks,st.handover,st.citations,st.recorded_at_ms FROM ops_org_orchestrator_statements AS st JOIN ops_workspace_participations AS p ON p.workspace_id=st.organization_id AND p.participation_id=st.participation_id WHERE st.turn_id=?1",
)
.as_str();
const JUDGMENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT statement_turn_id,criterion,judgment,evidence FROM ops_org_orchestrator_judgments WHERE selection_id=?1 ORDER BY statement_turn_id,CASE criterion WHEN 'GOAL' THEN 1 WHEN 'PLAN' THEN 2 WHEN 'RISKS' THEN 3 ELSE 4 END",
)
.as_str();
const SELECTION_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,state,engine,model,run_id,failure_code,created_at_ms,finished_at_ms,release_count,last_release_code,last_released_at_ms FROM ops_org_governance_turns AS g WHERE g.selection_id IS NULL AND g.motion_id IS NULL AND ((g.subject_kind='ORCHESTRATOR_STATEMENT' AND g.subject_id=?1) OR (g.subject_kind='ORCHESTRATOR_VERDICT' AND g.subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=?1))) ORDER BY g.created_at_ms,g.turn_id",
)
.as_str();
const DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.kind,d.cause,d.state,d.seat_revision,d.opened_at_ms,d.closed_at_ms,d.resolution,d.appointed_participation_id,p.agent_profile_id,d.signal_id,d.owner_grounds,d.prior_motion_id,d.prior_decision_id,d.selection_id,d.failed_rounds FROM ops_org_orchestrator_decisions AS d LEFT JOIN ops_workspace_participations AS p ON p.workspace_id=d.organization_id AND p.participation_id=d.appointed_participation_id WHERE d.organization_id=?1 AND d.decision_id=?2",
)
.as_str();
const OPEN_IDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT (SELECT motion_id FROM ops_org_orchestrator_motions WHERE organization_id=?1 AND state='OPEN'),(SELECT selection_id FROM ops_org_orchestrator_selections WHERE organization_id=?1 AND state='OPEN'),(SELECT decision_id FROM ops_org_orchestrator_decisions WHERE organization_id=?1 AND state='OPEN')",
)
.as_str();
const REPLACEMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT replacement_id,seat_revision,state,cause_kind,cause_id,opened_at_ms,closed_at_ms,closed_by_kind,closed_by_id FROM ops_org_orchestrator_replacements WHERE organization_id=?1 AND seat_revision=?2 ORDER BY CASE WHEN state='PENDING' THEN 0 ELSE 1 END,opened_at_ms DESC,replacement_id DESC LIMIT 1",
)
.as_str();
const ENDED_SEATS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.seat_revision,s.participation_id,p.agent_profile_id,s.seated_at_ms,s.ended_at_ms,s.basis,s.basis_ref FROM ops_org_orchestrator_seats AS s JOIN ops_workspace_participations AS p ON p.workspace_id=s.organization_id AND p.participation_id=s.participation_id WHERE s.organization_id=?1 ORDER BY s.seat_revision DESC LIMIT ?2",
)
.as_str();
const CLOSED_MOTIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.motion_id,m.seat_revision,p.origin,m.outcome,m.void_reason,m.opened_at_ms,m.closed_at_ms FROM ops_org_orchestrator_motions AS m JOIN ops_org_proceedings AS p ON p.subject_id=m.motion_id WHERE m.organization_id=?1 AND m.state='CLOSED' ORDER BY m.closed_at_ms DESC,m.motion_id DESC LIMIT ?2",
)
.as_str();
const CLOSED_SELECTIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT selection_id,replacement_id,seat_revision,round,outcome,not_selected_reason,void_reason,selected_participation_id,counts_as_failed_round,opened_at_ms,closed_at_ms FROM ops_org_orchestrator_selections WHERE organization_id=?1 AND state='CLOSED' ORDER BY closed_at_ms DESC,selection_id DESC LIMIT ?2",
)
.as_str();
const CLOSED_DECISIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT decision_id,kind,cause,state,resolution,opened_at_ms,closed_at_ms FROM ops_org_orchestrator_decisions WHERE organization_id=?1 AND state IN('RESOLVED','SUPERSEDED') ORDER BY closed_at_ms DESC,sequence DESC LIMIT ?2",
)
.as_str();

fn history_limit() -> Result<i64, OperationsError> {
    i64::try_from(MAX_ORCHESTRATOR_HISTORY).map_err(|_| OperationsError::Bounds(LABEL))
}

fn size(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

pub(in crate::organization::governance) fn profile_of(
    connection: &Connection,
    organization_id: Uuid,
    participation: Uuid,
) -> Result<MotionParticipant, OperationsError> {
    let profile: Vec<u8> = connection
        .query_row(
            PROFILE_SQL,
            params![organization_id.as_bytes(), participation.as_bytes()],
            |row| row.get(0),
        )
        .optional()?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    Ok(MotionParticipant {
        participation_id: decode_participation(participation.into_bytes().to_vec())?,
        profile_id: decode_profile(profile)?,
    })
}

/// A signal row, its stored facts and its Organization; `signals` replaces
/// the empty facts with the typed ones (unparseable facts are corrupt).
fn decode_signal_row(
    row: &Row<'_>,
) -> Result<(OrchestratorSignalView, String, Uuid), OperationsError> {
    let label = "organization orchestrator signal";
    let kind = OrchestratorSignalKind::decode(&row.get::<_, String>(1)?)?;
    let facts_json: String = row.get(5)?;
    let organization = decode_uuid(row.get(13)?)?;
    let empty = OrchestratorSignalFacts::VerifierStandingLost {
        baseline_ms: 0,
        mistakes: Vec::new(),
    };
    Ok((
        OrchestratorSignalView {
            signal_id: decode_uuid(row.get(0)?)?,
            kind,
            grounds_key: decode_uuid(row.get(2)?)?,
            seat_revision: count(row, 3, label)?,
            orchestrator_participation_id: decode_participation(row.get(4)?)?,
            facts: empty,
            detected_at_ms: row.get(6)?,
            state: OrchestratorSignalState::decode(&row.get::<_, String>(7)?)?,
            motion_id: optional_uuid(row.get(8)?)?,
            decision_id: optional_uuid(row.get(9)?)?,
            close_reason: optional_label(row.get(10)?, OrchestratorSignalCloseReason::decode)?,
            retry_after_ms: row.get(11)?,
            closed_at_ms: row.get(12)?,
        },
        facts_json,
        organization,
    ))
}

fn typed_facts(
    connection: &Connection,
    organization: Uuid,
    kind: OrchestratorSignalKind,
    facts_json: &str,
) -> Result<OrchestratorSignalFacts, OperationsError> {
    let corrupt = |_| OperationsError::Corrupt("organization orchestrator signal facts");
    Ok(match kind {
        OrchestratorSignalKind::PoorDirectResult => {
            let stored: StoredPoorDirectResult =
                serde_json::from_str(facts_json).map_err(corrupt)?;
            let organization_id = OrganizationId::from_uuid(organization)
                .map_err(|_| OperationsError::Corrupt(LABEL))?;
            OrchestratorSignalFacts::PoorDirectResult(PoorDirectResultFacts {
                team_id: stored.team_id,
                team_name: seat::team_name(connection, organization_id, stored.team_id)?,
                leadership_revision: stored.leadership_revision,
                mission_id: stored.mission_id,
                disposition_id: stored.disposition_id,
                plan_id: stored.plan_id,
                plan_revision: stored.plan_revision,
                accepted_stars: stored.accepted_stars,
                total_stars: stored.total_stars,
                obligations: stored.obligations,
                plan_started_at_ms: stored.plan_started_at_ms,
                decided_at_ms: stored.decided_at_ms,
            })
        }
        OrchestratorSignalKind::VerifierStandingLost => {
            let stored: StoredStandingLost = serde_json::from_str(facts_json).map_err(corrupt)?;
            let mistakes = stored
                .mistakes
                .iter()
                .map(|mistake| {
                    Ok(VerifierMistakeView {
                        selection_id: mistake.selection_id,
                        team_id: mistake.team_id,
                        leader: profile_of(connection, organization, mistake.leader)?,
                        selection_opened_at_ms: mistake.selection_opened_at_ms,
                        fact: MistakeFact::decode(&mistake.fact)?,
                        fact_id: mistake.fact_id,
                        fact_at_ms: mistake.fact_at_ms,
                    })
                })
                .collect::<Result<Vec<_>, OperationsError>>()?;
            OrchestratorSignalFacts::VerifierStandingLost {
                baseline_ms: stored.baseline_ms,
                mistakes,
            }
        }
    })
}

fn signals(
    connection: &Connection,
    sql: &str,
    params: &[&dyn crate::pg_db::ToPgParam],
) -> Result<Vec<OrchestratorSignalView>, OperationsError> {
    let rows = list(connection, sql, params, decode_signal_row)?;
    rows.into_iter()
        .map(|(mut view, facts_json, organization)| {
            view.facts = typed_facts(connection, organization, view.kind, &facts_json)?;
            Ok(view)
        })
        .collect()
}

pub(super) fn signal_view(
    connection: &Connection,
    signal_id: Uuid,
) -> Result<Option<OrchestratorSignalView>, OperationsError> {
    Ok(
        signals(connection, SIGNAL_SQL, params![signal_id.as_bytes()])?
            .into_iter()
            .next(),
    )
}

fn pending_signals(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Vec<OrchestratorSignalView>, OperationsError> {
    signals(
        connection,
        PENDING_SIGNALS_SQL,
        params![organization_id.into_uuid().as_bytes()],
    )
}

fn proceedings(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<OrchestratorProceedingsView, OperationsError> {
    let row = connection
        .query_row(PROCEEDINGS_SQL, params![motion_id.as_bytes()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<Vec<u8>>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, Option<i64>>(6)?,
                row.get::<_, Option<String>>(7)?,
            ))
        })
        .optional()?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    let (origin, signal_id, owner_grounds, phase, opinions, ballots, started, void) = row;
    let signal = match optional_uuid(signal_id)? {
        Some(signal_id) => {
            Some(signal_view(connection, signal_id)?.ok_or(OperationsError::Corrupt(LABEL))?)
        }
        None => None,
    };
    Ok(OrchestratorProceedingsView {
        origin: RecallOrigin::decode(&origin)?,
        signal,
        owner_grounds,
        phase: RecallPhase::decode(&phase)?,
        opinions_deadline_ms: opinions,
        ballots_deadline_ms: ballots,
        ballots_started_at_ms: started,
        void_cause: optional_label(void, RecallVoidCause::decode)?,
    })
}

fn decode_elector(row: &Row<'_>) -> Result<ElectorView, OperationsError> {
    Ok(ElectorView {
        elector: participant(row, 0)?,
        team_id: decode_uuid(row.get(2)?)?,
        team_name: row.get(3)?,
        leadership_revision_at_open: count(row, 4, LABEL)?,
        standing: ElectorStanding::decode(&row.get::<_, String>(5)?)?,
        still_leader: flag(row.get(6)?, LABEL)?,
    })
}

/// One vote with its frozen electorate, proceedings, acts and turns.
pub(super) fn motion_view(
    connection: &Connection,
    organization_id: OrganizationId,
    motion_id: Uuid,
) -> Result<Option<OrchestratorMotionView>, OperationsError> {
    let row = connection
        .query_row(
            MOTION_SQL,
            params![organization_id.into_uuid().as_bytes(), motion_id.as_bytes()],
            |row| {
                Ok((
                    count(row, 0, LABEL),
                    participant(row, 1),
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    [
                        count(row, 6, LABEL),
                        count(row, 7, LABEL),
                        count(row, 8, LABEL),
                    ],
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                    [
                        row.get::<_, Option<i64>>(11)?,
                        row.get::<_, Option<i64>>(12)?,
                        row.get::<_, Option<i64>>(13)?,
                        row.get::<_, Option<i64>>(14)?,
                    ],
                ))
            },
        )
        .optional()?;
    let Some((seat_revision, subject, state, opened, closed, thresholds, outcome, void, counts)) =
        row
    else {
        return Ok(None);
    };
    let [electorate_count, required_quorum, minimum_yes] = thresholds;
    let outcome = optional_label(outcome, OrchestratorMotionOutcome::decode)?;
    let part = |value: Option<i64>| {
        value
            .map(|value| u64::try_from(value).map_err(|_| OperationsError::Corrupt(LABEL)))
            .transpose()
    };
    let tally = match counts {
        [Some(yes), Some(no), Some(abstain), Some(absent)] => Some(MotionTally {
            yes_count: part(Some(yes))?.unwrap_or(0),
            no_count: part(Some(no))?.unwrap_or(0),
            abstain_count: part(Some(abstain))?.unwrap_or(0),
            absent_count: part(Some(absent))?.unwrap_or(0),
        }),
        [None, None, None, None] => None,
        _ => return Err(OperationsError::Corrupt(LABEL)),
    };
    let ballot_acts = ballot_acts(connection, motion_id)?;
    let invalid_count = size(
        ballot_acts
            .iter()
            .filter(|act| act.kind == RecallActKind::Invalid)
            .count(),
    );
    Ok(Some(OrchestratorMotionView {
        motion_id,
        organization_id,
        seat_revision: seat_revision?,
        subject: subject?,
        state: MotionState::decode(&state)?,
        opened_at_ms: opened,
        closed_at_ms: closed,
        electorate_count: electorate_count?,
        required_quorum: required_quorum?,
        minimum_yes: minimum_yes?,
        outcome,
        void_reason: optional_label(void, OrchestratorVoidReason::decode)?,
        tally,
        invalid_count,
        electorate: list(
            connection,
            ELECTORATE_SQL,
            params![motion_id.as_bytes()],
            decode_elector,
        )?,
        proceedings: proceedings(connection, motion_id)?,
        opinions: opinions(connection, motion_id)?,
        ballot_acts,
        exclusions: exclusions(connection, motion_id)?,
        turns: rows(connection, MOTION_TURNS_SQL, motion_id, decode_turn)?,
    }))
}

/// A member row and its statement as it counts, before candidacy is
/// derived.
struct MemberRow {
    member: OrchestratorSelectionMember,
    statement: Option<StatementState>,
}

fn decode_member(row: &Row<'_>) -> Result<MemberRow, OperationsError> {
    let may_verify: Option<i64> = row.get(13)?;
    Ok(MemberRow {
        member: OrchestratorSelectionMember {
            leader: participant(row, 0)?,
            team_id: decode_uuid(row.get(2)?)?,
            team_name: row.get(3)?,
            leadership_revision_at_open: count(row, 4, LABEL)?,
            joined_at_ms: row.get(5)?,
            accepted_count: count(row, 6, LABEL)?,
            high_difficulty_accepted_count: count(row, 7, LABEL)?,
            accepted_weight: count(row, 8, LABEL)?,
            assigned_weight: count(row, 9, LABEL)?,
            disqualified_reason: optional_label(row.get(10)?, DisqualifiedReason::decode)?,
            eligibility: MemberEligibility::decode(&row.get::<_, String>(11)?)?,
            fixed_role: optional_label(row.get(12)?, FixedRole::decode)?,
            candidacy: None,
            verifier_pool: None,
            may_verify: may_verify.map(|value| flag(value, LABEL)).transpose()?,
            result: optional_label(row.get(14)?, MemberResult::decode)?,
            rank: row
                .get::<_, Option<i64>>(15)?
                .map(|rank| u64::try_from(rank).map_err(|_| OperationsError::Corrupt(LABEL)))
                .transpose()?,
            tied: flag(row.get(16)?, LABEL)?,
            selected: flag(row.get(17)?, LABEL)?,
        },
        statement: counted_statement(
            row.get::<_, Option<String>>(18)?.as_deref(),
            row.get::<_, Option<String>>(19)?.as_deref(),
        )?,
    })
}

/// The statement a statement turn of a round recorded, without its
/// judgments.
pub(in crate::organization::governance) fn statement_by_turn(
    connection: &Connection,
    turn_id: Uuid,
) -> Result<Option<SuccessorStatementView>, OperationsError> {
    connection
        .query_row(STATEMENT_BY_TURN_SQL, params![turn_id.as_bytes()], |row| {
            Ok(decode_statement(row))
        })
        .optional()?
        .transpose()
}

/// One round with its frozen members, statements, judgments and turns.
pub(super) fn selection_view(
    connection: &Connection,
    organization_id: OrganizationId,
    selection_id: Uuid,
) -> Result<Option<OrchestratorSelectionView>, OperationsError> {
    let row = connection
        .query_row(
            SELECTION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                selection_id.as_bytes()
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    count(row, 1, LABEL),
                    count(row, 2, LABEL),
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    participant_at(row, 5),
                    [
                        row.get::<_, i64>(7)?,
                        row.get::<_, i64>(8)?,
                        row.get::<_, i64>(9)?,
                    ],
                    [
                        row.get::<_, Option<i64>>(10)?,
                        row.get::<_, Option<i64>>(11)?,
                    ],
                    [
                        row.get::<_, Option<String>>(12)?,
                        row.get::<_, Option<String>>(13)?,
                        row.get::<_, Option<String>>(14)?,
                    ],
                    participant_at(row, 15),
                    row.get::<_, Option<i64>>(17)?,
                ))
            },
        )
        .optional()?;
    let Some((
        replacement,
        revision,
        round,
        state,
        phase,
        verifier,
        times,
        ends,
        labels,
        selected,
        failed,
    )) = row
    else {
        return Ok(None);
    };
    let [opened, statements_deadline, verification_deadline] = times;
    let [verification_started, closed] = ends;
    let [outcome, reason, void] = labels;
    let state = SelectionState::decode(&state)?;
    let phase = SelectionPhase::decode(&phase)?;
    let running = state == SelectionState::Open && phase == SelectionPhase::Statements;
    Ok(Some(OrchestratorSelectionView {
        selection_id,
        organization_id,
        replacement_id: decode_uuid(replacement)?,
        seat_revision: revision?,
        round: round?,
        state,
        phase,
        verifier: verifier?,
        opened_at_ms: opened,
        statements_deadline_ms: statements_deadline,
        verification_deadline_ms: verification_deadline,
        verification_started_at_ms: verification_started,
        closed_at_ms: closed,
        outcome: optional_label(outcome, SelectionOutcome::decode)?,
        not_selected_reason: optional_label(reason, OrchestratorNotSelectedReason::decode)?,
        void_reason: optional_label(void, OrchestratorVoidReason::decode)?,
        selected: selected?,
        counts_as_failed_round: failed.map(|value| flag(value, LABEL)).transpose()?,
        members: round_members(connection, selection_id, running)?,
        statements: round_statements(connection, selection_id)?,
        turns: rows(connection, SELECTION_TURNS_SQL, selection_id, decode_turn)?,
    }))
}

/// A round's members with their candidacy and verifier pool derived from
/// the frozen facts and the statements.
fn round_members(
    connection: &Connection,
    selection_id: Uuid,
    statements_running: bool,
) -> Result<Vec<OrchestratorSelectionMember>, OperationsError> {
    let rows = list(
        connection,
        MEMBERS_SQL,
        params![selection_id.as_bytes()],
        decode_member,
    )?;
    rows.into_iter()
        .map(|row| {
            let mut member = row.member;
            let due = member.eligibility == MemberEligibility::Eligible
                && member.disqualified_reason.is_none()
                && member.fixed_role.is_none();
            let silent = due
                && !statements_running
                && row.statement.is_none()
                && ran_silent(connection, selection_id, member.leader.participation_id)?;
            member.candidacy = candidacy(due, row.statement, statements_running, silent);
            member.verifier_pool = verifier_pool(
                member.eligibility,
                member.disqualified_reason.is_some(),
                member.fixed_role,
                member.candidacy,
            );
            Ok(member)
        })
        .collect()
}

/// A round's statements, each with its judgments.
fn round_statements(
    connection: &Connection,
    selection_id: Uuid,
) -> Result<Vec<SuccessorStatementView>, OperationsError> {
    let mut statements = rows(connection, STATEMENTS_SQL, selection_id, decode_statement)?;
    for (turn_id, judgment) in rows(connection, JUDGMENTS_SQL, selection_id, decode_judgment)? {
        statements
            .iter_mut()
            .find(|statement| statement.turn_id == turn_id)
            .ok_or(OperationsError::Corrupt(LABEL))?
            .judgments
            .push(judgment);
    }
    Ok(statements)
}

fn participant_at(
    row: &Row<'_>,
    index: usize,
) -> Result<Option<MotionParticipant>, OperationsError> {
    let Some(participation_id) = optional_participation(row.get(index)?)? else {
        return Ok(None);
    };
    let profile: Option<Vec<u8>> = row.get(index + 1)?;
    Ok(Some(MotionParticipant {
        participation_id,
        profile_id: decode_profile(profile.ok_or(OperationsError::Corrupt(LABEL))?)?,
    }))
}

/// One owner decision with the facts of its kind.
pub(in crate::organization::governance) fn decision_view(
    connection: &Connection,
    organization_id: OrganizationId,
    decision_id: Uuid,
) -> Result<Option<OrchestratorDecisionView>, OperationsError> {
    let row = connection
        .query_row(
            DECISION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                decision_id.as_bytes()
            ],
            |row| {
                Ok((
                    [
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ],
                    count(row, 3, LABEL),
                    row.get::<_, i64>(4)?,
                    row.get::<_, Option<i64>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    participant_at(row, 7),
                    row.get::<_, Option<Vec<u8>>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                    [
                        row.get::<_, Option<Vec<u8>>>(11)?,
                        row.get::<_, Option<Vec<u8>>>(12)?,
                        row.get::<_, Option<Vec<u8>>>(13)?,
                    ],
                    row.get::<_, Option<i64>>(14)?,
                ))
            },
        )
        .optional()?;
    let Some((
        labels,
        revision,
        opened,
        closed,
        resolution,
        appointed,
        signal,
        grounds,
        ids,
        failed,
    )) = row
    else {
        return Ok(None);
    };
    let [kind, cause, state] = labels;
    let kind = OrchestratorDecisionKind::decode(&kind)?;
    let cause = OrchestratorDecisionCause::decode(&cause)?;
    let resolution = optional_label(resolution, OrchestratorResolution::decode)?;
    let [prior_motion, prior_decision, selection] = ids;
    let selection_id = optional_uuid(selection)?;
    let mut view = OrchestratorDecisionView {
        decision_id,
        kind,
        cause,
        state: OwnerDecisionState::decode(&state)?,
        seat_revision: revision?,
        opened_at_ms: opened,
        closed_at_ms: closed,
        resolution,
        appointed: appointed?,
        counts_as_retention: counts_as_retention(cause, resolution),
        allowed_resolutions: kind.allowed(),
        review: None,
        appointment: None,
        stalled: None,
    };
    match kind {
        OrchestratorDecisionKind::Review => {
            view.review = Some(review_facts(
                connection,
                organization_id,
                optional_uuid(signal)?,
                grounds,
                (optional_uuid(prior_motion)?, optional_uuid(prior_decision)?),
            )?);
        }
        OrchestratorDecisionKind::Appointment => {
            let selection_id = selection_id.ok_or(OperationsError::Corrupt(LABEL))?;
            view.appointment = Some(appointment_facts(
                connection,
                organization_id,
                selection_id,
            )?);
        }
        OrchestratorDecisionKind::SelectionStalled => {
            view.stalled = Some(OrchestratorStalledFacts {
                failed_rounds: failed
                    .map(|value| u64::try_from(value).map_err(|_| OperationsError::Corrupt(LABEL)))
                    .transpose()?
                    .ok_or(OperationsError::Corrupt(LABEL))?,
                last_selection_id: selection_id,
            });
        }
    }
    Ok(Some(view))
}

/// The facts of a review: its signal or the owner's grounds, and the
/// retention it follows (the full prior vote, or the prior decision).
fn review_facts(
    connection: &Connection,
    organization_id: OrganizationId,
    signal_id: Option<Uuid>,
    owner_grounds: Option<String>,
    (prior_motion_id, prior_decision_id): (Option<Uuid>, Option<Uuid>),
) -> Result<OrchestratorReviewFacts, OperationsError> {
    let signal = match signal_id {
        Some(id) => Some(signal_view(connection, id)?.ok_or(OperationsError::Corrupt(LABEL))?),
        None => None,
    };
    let prior_motion = match prior_motion_id {
        Some(id) => Some(Box::new(
            motion_view(connection, organization_id, id)?.ok_or(OperationsError::Corrupt(LABEL))?,
        )),
        None => None,
    };
    Ok(OrchestratorReviewFacts {
        signal,
        owner_grounds,
        prior_motion,
        prior_decision_id,
    })
}

/// Whether a resolution counts as a retention: non-null exactly for KEEP
/// and `KEEP_CURRENT`, false for a KEEP of too few leaders.
fn counts_as_retention(
    cause: OrchestratorDecisionCause,
    resolution: Option<OrchestratorResolution>,
) -> Option<bool> {
    match resolution {
        Some(OrchestratorResolution::Keep) => {
            Some(cause != OrchestratorDecisionCause::TooFewLeaders)
        }
        Some(OrchestratorResolution::KeepCurrent) => Some(true),
        _ => None,
    }
}

/// The ranked candidates of a round referred to the owner, in rank order,
/// with their statements.
fn appointment_facts(
    connection: &Connection,
    organization_id: OrganizationId,
    selection_id: Uuid,
) -> Result<OrchestratorAppointmentFacts, OperationsError> {
    let round = selection_view(connection, organization_id, selection_id)?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    let mut ranked: Vec<&OrchestratorSelectionMember> = round
        .members
        .iter()
        .filter(|member| member.rank.is_some())
        .collect();
    ranked.sort_by_key(|member| (member.rank, member.leader.participation_id.into_uuid()));
    let candidates = ranked
        .into_iter()
        .map(|member| {
            let statement = round
                .statements
                .iter()
                .find(|statement| {
                    statement.candidate.participation_id == member.leader.participation_id
                })
                .cloned()
                .ok_or(OperationsError::Corrupt(LABEL))?;
            Ok(AppointmentCandidate {
                member: member.clone(),
                statement,
            })
        })
        .collect::<Result<Vec<_>, OperationsError>>()?;
    Ok(OrchestratorAppointmentFacts {
        selection_id,
        candidates,
    })
}

/// The current seat's latest replacement.
fn replacement_view(
    connection: &Connection,
    seat: &Seat,
) -> Result<Option<ReplacementView>, OperationsError> {
    let row = connection
        .query_row(
            REPLACEMENT_SQL,
            params![
                seat.organization_id.into_uuid().as_bytes(),
                signed(seat.revision)?
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    count(row, 1, LABEL),
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, Option<i64>>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, Option<Vec<u8>>>(8)?,
                ))
            },
        )
        .optional()?;
    let Some((id, revision, state, cause_kind, cause_id, opened, closed, by_kind, by_id)) = row
    else {
        return Ok(None);
    };
    let replacement_id = decode_uuid(id)?;
    let closed_by = match (by_kind, by_id) {
        (Some(kind), Some(id)) => Some((ReplacementClosedByKind::decode(&kind)?, decode_uuid(id)?)),
        (None, None) => None,
        _ => return Err(OperationsError::Corrupt(LABEL)),
    };
    Ok(Some(ReplacementView {
        replacement_id,
        seat_revision: revision?,
        state: ReplacementState::decode(&state)?,
        cause_kind: ReplacementCauseKind::decode(&cause_kind)?,
        cause_id: decode_uuid(cause_id)?,
        failed_rounds: failed_rounds(connection, replacement_id)?,
        opened_at_ms: opened,
        closed_at_ms: closed,
        closed_by,
    }))
}

fn history(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<OrchestratorHistory, OperationsError> {
    let organization = organization_id.into_uuid();
    let limit = history_limit()?;
    let seats = list(
        connection,
        ENDED_SEATS_SQL,
        params![organization.as_bytes(), limit],
        |row| {
            Ok(EndedSeatView {
                seat_revision: count(row, 0, LABEL)?,
                actor: participant(row, 1)?,
                seated_at_ms: row.get(3)?,
                ended_at_ms: row.get(4)?,
                basis: SeatBasis::decode(&row.get::<_, String>(5)?)?,
                basis_ref: optional_uuid(row.get(6)?)?,
            })
        },
    )?;
    let motions = list(
        connection,
        CLOSED_MOTIONS_SQL,
        params![organization.as_bytes(), limit],
        |row| {
            Ok(OrchestratorMotionSummary {
                motion_id: decode_uuid(row.get(0)?)?,
                seat_revision: count(row, 1, LABEL)?,
                origin: RecallOrigin::decode(&row.get::<_, String>(2)?)?,
                outcome: OrchestratorMotionOutcome::decode(&row.get::<_, String>(3)?)?,
                void_reason: optional_label(row.get(4)?, OrchestratorVoidReason::decode)?,
                opened_at_ms: row.get(5)?,
                closed_at_ms: row.get(6)?,
            })
        },
    )?;
    let selections = list(
        connection,
        CLOSED_SELECTIONS_SQL,
        params![organization.as_bytes(), limit],
        |row| {
            Ok(OrchestratorSelectionSummary {
                selection_id: decode_uuid(row.get(0)?)?,
                replacement_id: decode_uuid(row.get(1)?)?,
                seat_revision: count(row, 2, LABEL)?,
                round: count(row, 3, LABEL)?,
                outcome: SelectionOutcome::decode(&row.get::<_, String>(4)?)?,
                not_selected_reason: optional_label(
                    row.get(5)?,
                    OrchestratorNotSelectedReason::decode,
                )?,
                void_reason: optional_label(row.get(6)?, OrchestratorVoidReason::decode)?,
                selected_participation_id: optional_participation(row.get(7)?)?,
                counts_as_failed_round: flag(row.get(8)?, LABEL)?,
                opened_at_ms: row.get(9)?,
                closed_at_ms: row.get(10)?,
            })
        },
    )?;
    let decisions = list(
        connection,
        CLOSED_DECISIONS_SQL,
        params![organization.as_bytes(), limit],
        |row| {
            let cause = OrchestratorDecisionCause::decode(&row.get::<_, String>(2)?)?;
            let resolution = optional_label(row.get(4)?, OrchestratorResolution::decode)?;
            Ok(OrchestratorDecisionSummary {
                decision_id: decode_uuid(row.get(0)?)?,
                kind: OrchestratorDecisionKind::decode(&row.get::<_, String>(1)?)?,
                cause,
                state: OwnerDecisionState::decode(&row.get::<_, String>(3)?)?,
                resolution,
                counts_as_retention: counts_as_retention(cause, resolution),
                opened_at_ms: row.get(5)?,
                closed_at_ms: row.get(6)?,
            })
        },
    )?;
    Ok(OrchestratorHistory {
        seats,
        motions,
        selections,
        decisions,
    })
}

/// The Organization's Orchestrator governance.
pub(super) fn governance(
    connection: &Connection,
    seat: &Seat,
) -> Result<OrganizationOrchestratorGovernance, OperationsError> {
    let organization_id = seat.organization_id;
    let organization = organization_id.into_uuid();
    let pending = seat::pending_replacement(connection, organization_id)?;
    let retention = seat::retention(connection, seat)?;
    let baseline = seat::baseline(connection, seat)?;
    let mistakes = seat::seat_mistakes(connection, seat, baseline)?;
    let leaders = seat::leaders(connection, organization_id)?;
    let counted = leaders.iter().filter(|leader| !leader.unresponsive).count();
    let thresholds = orchestrator_thresholds(counted).map_err(invariant(LABEL))?;
    let leader_views = leaders
        .iter()
        .map(|leader| {
            let eligibility = leader.eligibility();
            Ok(OrchestratorLeaderView {
                team_id: leader.team_id,
                team_name: Some(leader.team_name.clone()),
                leader: leader.actor,
                leadership_revision: leader.leadership_revision,
                standing: leader.standing(),
                candidate_block: (eligibility != MemberEligibility::Eligible)
                    .then_some(eligibility),
                disqualified_reason: leader.qualification.err().map(disqualified).transpose()?,
            })
        })
        .collect::<Result<Vec<_>, OperationsError>>()?;
    let (motion, selection, decision) =
        connection.query_row(OPEN_IDS_SQL, params![organization.as_bytes()], |row| {
            Ok((
                row.get::<_, Option<Vec<u8>>>(0)?,
                row.get::<_, Option<Vec<u8>>>(1)?,
                row.get::<_, Option<Vec<u8>>>(2)?,
            ))
        })?;
    let motion = match optional_uuid(motion)? {
        Some(id) => motion_view(connection, organization_id, id)?,
        None => None,
    };
    let selection = match optional_uuid(selection)? {
        Some(id) => selection_view(connection, organization_id, id)?,
        None => None,
    };
    let owner_decision = match optional_uuid(decision)? {
        Some(id) => decision_view(connection, organization_id, id)?,
        None => None,
    };
    Ok(OrganizationOrchestratorGovernance {
        organization_id,
        orchestrator: OrchestratorSeatView {
            actor: seat.actor,
            seat_revision: seat.revision,
            seated_at_ms: seat.seated_at_ms,
            standing: if pending.is_some_and(|(_, revision)| revision == seat.revision) {
                OrchestratorStanding::ReplacementPending
            } else {
                OrchestratorStanding::Seated
            },
            retention,
            verifier_mistakes: size(mistakes.len()),
            verifier_baseline_ms: baseline,
        },
        policy: OrchestratorPolicyView {
            leader_count: size(leaders.len()),
            counted_leader_count: size(counted),
            vote_possible: thresholds.is_some(),
            required_quorum: thresholds.map(|thresholds| size(thresholds.required_quorum)),
            minimum_yes: thresholds.map(|thresholds| size(thresholds.minimum_yes_votes)),
        },
        leaders: leader_views,
        pending_signals: pending_signals(connection, organization_id)?,
        replacement: replacement_view(connection, seat)?,
        motion,
        selection,
        owner_decision,
        history: history(connection, organization_id)?,
    })
}
