//! Read models of selections and owner decisions. Every value comes from
//! reads in the caller's transaction.

use uuid::Uuid;

use crate::OperationsError;
use crate::pg_db::{Connection, OptionalExtension, Row, params};

use super::super::super::mission::{decode_profile, decode_uuid};
use super::super::super::types::OrganizationId;
use super::super::projection::{count, flag, optional_count, optional_participation};
use super::super::types::MotionParticipant;
use super::types::{
    Criterion, DisqualifiedReason, Judgment, MAX_SELECTIONS_PER_READ, MemberStanding,
    OrganizationOwnerDecisionView, OrganizationSuccessorSelectionSummary,
    OrganizationSuccessorSelectionView, OwnerDecisionKind, OwnerDecisionState, OwnerResolution,
    SelectionNotSelectedReason, SelectionOutcome, SelectionPhase, SelectionState,
    SelectionVoidReason, StatementInvalidReason, StatementState, SuccessorJudgmentView,
    SuccessorSelectionMember, SuccessorStatementSectionsView, SuccessorStatementView,
    SuccessorTurnView, TurnState, TurnSubjectKind, stored_label,
};

const LIST_SELECTIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.selection_id,s.round,s.state,s.phase,s.outcome,s.not_selected_reason,COALESCE(c.cause,s.void_reason),s.selected_participation_id,s.opened_at_ms,s.statements_deadline_ms,s.verification_deadline_ms,s.closed_at_ms FROM ops_org_successor_selections AS s LEFT JOIN ops_org_successor_selection_void_causes AS c ON c.selection_id=s.selection_id WHERE s.organization_id=?1 AND s.team_id=?2 ORDER BY s.opened_at_ms DESC,s.round DESC LIMIT ?3",
)
.as_str();
const SELECT_SELECTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.leadership_revision_at_open,s.leadership_revision_after,s.excluded_participation_id,xp.agent_profile_id,s.verifier_participation_id,vp.agent_profile_id,s.selected_participation_id,sp.agent_profile_id,s.verification_started_at_ms FROM ops_org_successor_selections AS s JOIN ops_workspace_participations AS vp ON vp.workspace_id=s.organization_id AND vp.participation_id=s.verifier_participation_id LEFT JOIN ops_workspace_participations AS xp ON xp.workspace_id=s.organization_id AND xp.participation_id=s.excluded_participation_id LEFT JOIN ops_workspace_participations AS sp ON sp.workspace_id=s.organization_id AND sp.participation_id=s.selected_participation_id WHERE s.selection_id=?1 AND s.organization_id=?2 AND s.team_id=?3",
)
.as_str();
const SELECT_SUMMARY_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.selection_id,s.round,s.state,s.phase,s.outcome,s.not_selected_reason,COALESCE(c.cause,s.void_reason),s.selected_participation_id,s.opened_at_ms,s.statements_deadline_ms,s.verification_deadline_ms,s.closed_at_ms FROM ops_org_successor_selections AS s LEFT JOIN ops_org_successor_selection_void_causes AS c ON c.selection_id=s.selection_id WHERE s.selection_id=?1",
)
.as_str();
const SELECT_MEMBERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT sm.participation_id,p.agent_profile_id,sm.joined_at_ms,sm.accepted_count,sm.high_difficulty_accepted_count,sm.accepted_weight,sm.assigned_weight,sm.disqualified_reason,sm.standing,sm.tied,sm.selected FROM ops_org_successor_selection_members AS sm JOIN ops_workspace_participations AS p ON p.workspace_id=sm.organization_id AND p.participation_id=sm.participation_id WHERE sm.selection_id=?1 ORDER BY sm.participation_id",
)
.as_str();
const SELECT_STATEMENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT st.turn_id,st.participation_id,p.agent_profile_id,st.state,st.invalid_reason,st.decline_reason,st.goal,st.plan,st.risks,st.handover,st.citations,st.recorded_at_ms FROM ops_org_successor_statements AS st JOIN ops_workspace_participations AS p ON p.workspace_id=st.organization_id AND p.participation_id=st.participation_id WHERE st.selection_id=?1 ORDER BY st.participation_id",
)
.as_str();
const SELECT_STATEMENT_BY_TURN_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT st.turn_id,st.participation_id,p.agent_profile_id,st.state,st.invalid_reason,st.decline_reason,st.goal,st.plan,st.risks,st.handover,st.citations,st.recorded_at_ms FROM ops_org_successor_statements AS st JOIN ops_workspace_participations AS p ON p.workspace_id=st.organization_id AND p.participation_id=st.participation_id WHERE st.turn_id=?1",
)
.as_str();
const SELECT_JUDGMENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT statement_turn_id,criterion,judgment,evidence FROM ops_org_successor_judgments WHERE selection_id=?1 ORDER BY statement_turn_id,CASE criterion WHEN 'GOAL' THEN 1 WHEN 'PLAN' THEN 2 WHEN 'RISKS' THEN 3 ELSE 4 END",
)
.as_str();
const SELECT_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,state,engine,model,run_id,failure_code,created_at_ms,finished_at_ms,release_count,last_release_code,last_released_at_ms FROM ops_org_governance_turns WHERE selection_id=?1 ORDER BY created_at_ms,turn_id",
)
.as_str();
const SELECT_MOTION_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,state,engine,model,run_id,failure_code,created_at_ms,finished_at_ms,release_count,last_release_code,last_released_at_ms FROM ops_org_governance_turns WHERE motion_id=?1 ORDER BY created_at_ms,turn_id",
)
.as_str();
const SELECT_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT decision_id,kind,state,leadership_revision_at_open,opening_selection_id,opened_at_ms,resolution,closed_at_ms FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND decision_id=?3",
)
.as_str();
const OPEN_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT decision_id,kind,state,leadership_revision_at_open,opening_selection_id,opened_at_ms,resolution,closed_at_ms FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND state='OPEN' ORDER BY opened_at_ms DESC,kind LIMIT 1",
)
.as_str();

fn decode_summary(row: &Row<'_>) -> Result<OrganizationSuccessorSelectionSummary, OperationsError> {
    let label = "organization successor selection";
    Ok(OrganizationSuccessorSelectionSummary {
        selection_id: decode_uuid(row.get(0)?)?,
        round: count(row, 1, label)?,
        state: SelectionState::decode(&row.get::<_, String>(2)?)?,
        phase: SelectionPhase::decode(&row.get::<_, String>(3)?)?,
        outcome: stored_label(row.get(4)?, SelectionOutcome::decode)?,
        not_selected_reason: stored_label(row.get(5)?, SelectionNotSelectedReason::decode)?,
        void_reason: stored_label(row.get(6)?, SelectionVoidReason::decode)?,
        selected_participation_id: optional_participation(row.get(7)?)?,
        opened_at_ms: row.get(8)?,
        statements_deadline_ms: row.get(9)?,
        verification_deadline_ms: row.get(10)?,
        closed_at_ms: row.get(11)?,
    })
}

/// The OPEN selection and the newest selections of a Team.
pub(in crate::organization::governance) fn selection_summaries(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<
    (
        Option<OrganizationSuccessorSelectionSummary>,
        Vec<OrganizationSuccessorSelectionSummary>,
    ),
    OperationsError,
> {
    let limit = i64::try_from(MAX_SELECTIONS_PER_READ)
        .map_err(|_| OperationsError::Bounds("organization successor selection read"))?;
    let mut statement = connection.prepare(LIST_SELECTIONS_SQL)?;
    let selections = statement
        .query_map(
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                limit
            ],
            |row| Ok(decode_summary(row)),
        )?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    let open = selections
        .iter()
        .find(|summary| summary.state == SelectionState::Open)
        .copied();
    Ok((open, selections))
}

/// A participation and its profile from two adjacent nullable columns.
pub(in crate::organization::governance) fn participant(
    row: &Row<'_>,
    index: usize,
    label: &'static str,
) -> Result<Option<MotionParticipant>, OperationsError> {
    let Some(participation_id) = optional_participation(row.get(index)?)? else {
        return Ok(None);
    };
    let profile: Option<Vec<u8>> = row.get(index + 1)?;
    Ok(Some(MotionParticipant {
        participation_id,
        profile_id: decode_profile(profile.ok_or(OperationsError::Corrupt(label))?)?,
    }))
}

fn decode_member(row: &Row<'_>) -> Result<SuccessorSelectionMember, OperationsError> {
    let label = "organization successor selection member";
    Ok(SuccessorSelectionMember {
        member: participant(row, 0, label)?.ok_or(OperationsError::Corrupt(label))?,
        joined_at_ms: row.get(2)?,
        accepted_count: count(row, 3, label)?,
        high_difficulty_accepted_count: count(row, 4, label)?,
        accepted_weight: count(row, 5, label)?,
        assigned_weight: count(row, 6, label)?,
        disqualified_reason: stored_label(row.get(7)?, DisqualifiedReason::decode)?,
        standing: stored_label(row.get(8)?, MemberStanding::decode)?,
        tied: flag(row.get(9)?, label)?,
        selected: flag(row.get(10)?, label)?,
    })
}

pub(in crate::organization::governance) fn decode_statement(
    row: &Row<'_>,
) -> Result<SuccessorStatementView, OperationsError> {
    let label = "organization successor statement";
    let sections = [
        row.get::<_, Option<String>>(6)?,
        row.get::<_, Option<String>>(7)?,
        row.get::<_, Option<String>>(8)?,
        row.get::<_, Option<String>>(9)?,
    ];
    let citations: Option<String> = row.get(10)?;
    let sections = match (sections, citations) {
        ([Some(goal), Some(plan), Some(risks), Some(handover)], Some(citations)) => {
            Some(SuccessorStatementSectionsView {
                goal,
                plan,
                risks,
                handover,
                citations: citations
                    .split(',')
                    .map(|id| Uuid::parse_str(id).map_err(|_| OperationsError::Corrupt(label)))
                    .collect::<Result<_, _>>()?,
            })
        }
        ([None, None, None, None], None) => None,
        _ => return Err(OperationsError::Corrupt(label)),
    };
    Ok(SuccessorStatementView {
        turn_id: decode_uuid(row.get(0)?)?,
        candidate: participant(row, 1, label)?.ok_or(OperationsError::Corrupt(label))?,
        state: StatementState::decode(&row.get::<_, String>(3)?)?,
        invalid_reason: stored_label(row.get(4)?, StatementInvalidReason::decode)?,
        decline_reason: row.get(5)?,
        sections,
        recorded_at_ms: row.get(11)?,
        judgments: Vec::new(),
    })
}

/// The statement a statement turn recorded, without its judgments.
pub(super) fn statement_by_turn(
    connection: &Connection,
    turn_id: Uuid,
) -> Result<Option<SuccessorStatementView>, OperationsError> {
    connection
        .query_row(
            SELECT_STATEMENT_BY_TURN_SQL,
            params![turn_id.as_bytes()],
            |row| Ok(decode_statement(row)),
        )
        .optional()?
        .transpose()
}

pub(in crate::organization::governance) fn decode_turn(
    row: &Row<'_>,
) -> Result<SuccessorTurnView, OperationsError> {
    let label = "organization governance turn";
    Ok(SuccessorTurnView {
        turn_id: decode_uuid(row.get(0)?)?,
        subject_kind: TurnSubjectKind::decode(&row.get::<_, String>(1)?)?,
        subject_id: decode_uuid(row.get(2)?)?,
        actor: participant(row, 3, label)?.ok_or(OperationsError::Corrupt(label))?,
        attempt: count(row, 5, label)?,
        state: TurnState::decode(&row.get::<_, String>(6)?)?,
        engine: row.get(7)?,
        model: row.get(8)?,
        run_id: row
            .get::<_, Option<Vec<u8>>>(9)?
            .map(decode_uuid)
            .transpose()?,
        failure_code: row.get(10)?,
        created_at_ms: row.get(11)?,
        finished_at_ms: row.get(12)?,
        release_count: count(row, 13, label)?,
        last_release_code: row.get(14)?,
        last_released_at_ms: row.get(15)?,
    })
}

/// Every governance turn of a recall motion, in creation order.
pub(in crate::organization::governance) fn motion_turns(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<Vec<SuccessorTurnView>, OperationsError> {
    rows(connection, SELECT_MOTION_TURNS_SQL, motion_id, decode_turn)
}

/// Rows of one query keyed by one id, decoded.
pub(in crate::organization::governance) fn rows<T>(
    connection: &Connection,
    sql: &str,
    selection_id: Uuid,
    decode: fn(&Row<'_>) -> Result<T, OperationsError>,
) -> Result<Vec<T>, OperationsError> {
    let mut statement = connection.prepare(sql)?;
    statement
        .query_map(params![selection_id.as_bytes()], |row| Ok(decode(row)))?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .collect()
}

pub(in crate::organization::governance) fn decode_judgment(
    row: &Row<'_>,
) -> Result<(Uuid, SuccessorJudgmentView), OperationsError> {
    Ok((
        decode_uuid(row.get(0)?)?,
        SuccessorJudgmentView {
            criterion: Criterion::decode(&row.get::<_, String>(1)?)?,
            judgment: Judgment::decode(&row.get::<_, String>(2)?)?,
            evidence: row.get(3)?,
        },
    ))
}

/// Selection columns beyond the summary.
struct Header {
    at_open: u64,
    after: Option<u64>,
    excluded: Option<MotionParticipant>,
    verifier: MotionParticipant,
    selected: Option<MotionParticipant>,
    verification_started_at_ms: Option<i64>,
}

fn decode_header(row: &Row<'_>) -> Result<Header, OperationsError> {
    let label = "organization successor selection";
    Ok(Header {
        at_open: count(row, 0, label)?,
        after: optional_count(row, 1, label)?,
        excluded: participant(row, 2, label)?,
        verifier: participant(row, 4, label)?.ok_or(OperationsError::Corrupt(label))?,
        selected: participant(row, 6, label)?,
        verification_started_at_ms: row.get(8)?,
    })
}

/// One selection with its members, statements, judgments and turns.
pub(super) fn selection_view(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    selection_id: Uuid,
) -> Result<Option<OrganizationSuccessorSelectionView>, OperationsError> {
    let header = connection
        .query_row(
            SELECT_SELECTION_SQL,
            params![
                selection_id.as_bytes(),
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes()
            ],
            |row| Ok(decode_header(row)),
        )
        .optional()?
        .transpose()?;
    let Some(header) = header else {
        return Ok(None);
    };
    let summary = connection.query_row(
        SELECT_SUMMARY_SQL,
        params![selection_id.as_bytes()],
        |row| Ok(decode_summary(row)),
    )??;
    let mut statements = rows(
        connection,
        SELECT_STATEMENTS_SQL,
        selection_id,
        decode_statement,
    )?;
    for (statement_turn, judgment) in rows(
        connection,
        SELECT_JUDGMENTS_SQL,
        selection_id,
        decode_judgment,
    )? {
        if let Some(statement) = statements
            .iter_mut()
            .find(|statement| statement.turn_id == statement_turn)
        {
            statement.judgments.push(judgment);
        }
    }
    Ok(Some(OrganizationSuccessorSelectionView {
        selection_id,
        organization_id,
        team_id,
        round: summary.round,
        state: summary.state,
        phase: summary.phase,
        leadership_revision_at_open: header.at_open,
        leadership_revision_after: header.after,
        excluded: header.excluded,
        verifier: header.verifier,
        opened_at_ms: summary.opened_at_ms,
        statements_deadline_ms: summary.statements_deadline_ms,
        verification_deadline_ms: summary.verification_deadline_ms,
        verification_started_at_ms: header.verification_started_at_ms,
        closed_at_ms: summary.closed_at_ms,
        outcome: summary.outcome,
        not_selected_reason: summary.not_selected_reason,
        void_reason: summary.void_reason,
        selected: header.selected,
        members: rows(connection, SELECT_MEMBERS_SQL, selection_id, decode_member)?,
        statements,
        turns: rows(connection, SELECT_TURNS_SQL, selection_id, decode_turn)?,
    }))
}

fn decode_decision(row: &Row<'_>) -> Result<OrganizationOwnerDecisionView, OperationsError> {
    let label = "organization owner decision";
    Ok(OrganizationOwnerDecisionView {
        decision_id: decode_uuid(row.get(0)?)?,
        kind: OwnerDecisionKind::decode(&row.get::<_, String>(1)?)?,
        state: OwnerDecisionState::decode(&row.get::<_, String>(2)?)?,
        leadership_revision_at_open: count(row, 3, label)?,
        opening_selection_id: row
            .get::<_, Option<Vec<u8>>>(4)?
            .map(decode_uuid)
            .transpose()?,
        opened_at_ms: row.get(5)?,
        resolution: stored_label(row.get(6)?, OwnerResolution::decode)?,
        closed_at_ms: row.get(7)?,
    })
}

pub(super) fn owner_decision(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    decision_id: Uuid,
) -> Result<Option<OrganizationOwnerDecisionView>, OperationsError> {
    connection
        .query_row(
            SELECT_DECISION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                decision_id.as_bytes()
            ],
            |row| Ok(decode_decision(row)),
        )
        .optional()?
        .transpose()
}

/// The newest OPEN owner decision of the Team.
pub(in crate::organization::governance) fn open_owner_decision(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Option<OrganizationOwnerDecisionView>, OperationsError> {
    connection
        .query_row(
            OPEN_DECISION_SQL,
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| Ok(decode_decision(row)),
        )
        .optional()?
        .transpose()
}
