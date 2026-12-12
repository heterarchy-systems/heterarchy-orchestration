//! Linked ACTIVE Organization governance decision and procedure queries for
//! the Situation Board.

use crate::OperationsError;
use crate::organization::OrganizationId;
use crate::organization::governance::{
    MotionKind, MotionOutcome, MotionState, MotionVoidReason, OrchestratorDecisionCause,
    OrchestratorDecisionKind, OrchestratorMotionOutcome, OrchestratorNotSelectedReason,
    OrchestratorResolution, OrchestratorVoidReason, OwnerDecisionKind, OwnerDecisionState,
    OwnerResolution, RecallPhase, RecallVoidCause, ReplacementCauseKind,
    SelectionNotSelectedReason, SelectionOutcome, SelectionPhase, SelectionState,
    SelectionVoidReason,
};
use crate::pg_db::{Connection, Row, params};

use super::{
    RECENT_CLOSED_DECISIONS_LIMIT, RECENT_CLOSED_PROCEDURES_LIMIT,
    SituationBoardOrchestratorDecisionRead, SituationBoardOrchestratorMotionRead,
    SituationBoardOrchestratorReplacementRead, SituationBoardOrchestratorSelectionRead,
    SituationBoardSuccessorSelectionRead, SituationBoardTeamMotionRead,
    SituationBoardTeamOwnerDecisionRead, account_active, decode_uuid, max_activity,
    non_negative_count, non_negative_ts, optional_non_negative_ts, query_limit, require_non_empty,
};

pub(super) struct GovernanceReadBundle {
    pub(super) team_owner_decisions: Vec<SituationBoardTeamOwnerDecisionRead>,
    pub(super) orchestrator_decisions: Vec<SituationBoardOrchestratorDecisionRead>,
    pub(super) team_motions: Vec<SituationBoardTeamMotionRead>,
    pub(super) successor_selections: Vec<SituationBoardSuccessorSelectionRead>,
    pub(super) orchestrator_motions: Vec<SituationBoardOrchestratorMotionRead>,
    pub(super) orchestrator_selections: Vec<SituationBoardOrchestratorSelectionRead>,
    pub(super) pending_orchestrator_replacements: Vec<SituationBoardOrchestratorReplacementRead>,
}

const SELECT_OPEN_TEAM_DECISIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.decision_id,d.team_id,t.name,d.kind,d.state,d.resolution,d.opened_at_ms,d.closed_at_ms FROM ops_org_owner_decisions AS d JOIN ops_teams AS t ON t.workspace_id=d.organization_id AND t.team_id=d.team_id WHERE d.organization_id=?1 AND d.state='OPEN' ORDER BY d.opened_at_ms ASC,d.decision_id ASC LIMIT ?2",
)
.as_str();
const SELECT_CLOSED_TEAM_DECISIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.decision_id,d.team_id,t.name,d.kind,d.state,d.resolution,d.opened_at_ms,d.closed_at_ms FROM ops_org_owner_decisions AS d JOIN ops_teams AS t ON t.workspace_id=d.organization_id AND t.team_id=d.team_id WHERE d.organization_id=?1 AND d.state IN('RESOLVED','SUPERSEDED') ORDER BY d.closed_at_ms DESC,d.decision_id ASC LIMIT ?2",
)
.as_str();

const SELECT_OPEN_ORCHESTRATOR_DECISIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.decision_id,d.kind,d.cause,d.state,d.resolution,d.opened_at_ms,d.closed_at_ms FROM ops_org_orchestrator_decisions AS d WHERE d.organization_id=?1 AND d.state='OPEN' ORDER BY d.opened_at_ms ASC,d.decision_id ASC LIMIT ?2",
)
.as_str();
const SELECT_CLOSED_ORCHESTRATOR_DECISIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.decision_id,d.kind,d.cause,d.state,d.resolution,d.opened_at_ms,d.closed_at_ms FROM ops_org_orchestrator_decisions AS d WHERE d.organization_id=?1 AND d.state IN('RESOLVED','SUPERSEDED') ORDER BY d.closed_at_ms DESC,d.decision_id ASC LIMIT ?2",
)
.as_str();

macro_rules! team_motion_select {
    ($tail:literal) => {
        concat!(
            "SELECT m.motion_id,m.team_id,t.name,m.kind,m.state,m.outcome,m.void_reason,m.opened_at_ms,m.deadline_at_ms,m.closed_at_ms,p.phase,p.opinions_deadline_ms,p.ballots_deadline_ms,p.ballots_started_at_ms,p.void_cause,(SELECT MAX(o.recorded_at_ms) FROM ops_org_proceeding_opinions AS o WHERE o.subject_id=m.motion_id),(SELECT MAX(a.recorded_at_ms) FROM ops_org_proceeding_ballot_acts AS a WHERE a.subject_id=m.motion_id),(SELECT MAX(b.recorded_at_ms) FROM ops_org_motion_ballots AS b WHERE b.motion_id=m.motion_id),(SELECT MAX(g.dispatched_at_ms) FROM ops_org_governance_turns AS g WHERE g.motion_id=m.motion_id),(SELECT MAX(g.finished_at_ms) FROM ops_org_governance_turns AS g WHERE g.motion_id=m.motion_id) FROM ops_org_motions AS m JOIN ops_teams AS t ON t.workspace_id=m.organization_id AND t.team_id=m.team_id LEFT JOIN ops_org_proceedings AS p ON p.motion_id=m.motion_id AND p.scope='TEAM_RECALL' ",
            $tail
        )
    };
}

const SELECT_OPEN_TEAM_MOTIONS_SQL: &str = crate::static_sql::StaticSql::dml(team_motion_select!(
    "WHERE m.organization_id=?1 AND m.state='OPEN' ORDER BY m.opened_at_ms ASC,m.motion_id ASC LIMIT ?2"
))
.as_str();
const SELECT_CLOSED_TEAM_MOTIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(team_motion_select!(
        "WHERE m.organization_id=?1 AND m.state='CLOSED' ORDER BY m.closed_at_ms DESC,m.motion_id ASC LIMIT ?2"
    ))
    .as_str();

macro_rules! successor_selection_select {
    ($tail:literal) => {
        concat!(
            "SELECT s.selection_id,s.team_id,t.name,s.round,s.state,s.phase,s.outcome,s.not_selected_reason,s.void_reason,vc.cause,s.opened_at_ms,s.statements_deadline_ms,s.verification_deadline_ms,s.verification_started_at_ms,s.closed_at_ms,(SELECT MAX(st.recorded_at_ms) FROM ops_org_successor_statements AS st WHERE st.selection_id=s.selection_id),(SELECT MAX(j.recorded_at_ms) FROM ops_org_successor_judgments AS j WHERE j.selection_id=s.selection_id),(SELECT MAX(g.dispatched_at_ms) FROM ops_org_governance_turns AS g WHERE g.selection_id=s.selection_id),(SELECT MAX(g.finished_at_ms) FROM ops_org_governance_turns AS g WHERE g.selection_id=s.selection_id) FROM ops_org_successor_selections AS s JOIN ops_teams AS t ON t.workspace_id=s.organization_id AND t.team_id=s.team_id LEFT JOIN ops_org_successor_selection_void_causes AS vc ON vc.selection_id=s.selection_id ",
            $tail
        )
    };
}

const SELECT_OPEN_SUCCESSOR_SELECTIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(successor_selection_select!(
        "WHERE s.organization_id=?1 AND s.state='OPEN' ORDER BY s.opened_at_ms ASC,s.selection_id ASC LIMIT ?2"
    ))
    .as_str();
const SELECT_CLOSED_SUCCESSOR_SELECTIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(successor_selection_select!(
        "WHERE s.organization_id=?1 AND s.state='CLOSED' ORDER BY s.closed_at_ms DESC,s.selection_id ASC LIMIT ?2"
    ))
    .as_str();

macro_rules! orchestrator_motion_select {
    ($tail:literal) => {
        concat!(
            "SELECT m.motion_id,m.state,m.outcome,m.void_reason,m.opened_at_ms,m.closed_at_ms,p.phase,p.opinions_deadline_ms,p.ballots_deadline_ms,p.ballots_started_at_ms,p.void_cause,(SELECT MAX(o.recorded_at_ms) FROM ops_org_proceeding_opinions AS o WHERE o.subject_id=m.motion_id),(SELECT MAX(a.recorded_at_ms) FROM ops_org_proceeding_ballot_acts AS a WHERE a.subject_id=m.motion_id),(SELECT MAX(g.dispatched_at_ms) FROM ops_org_governance_turns AS g WHERE g.subject_id=m.motion_id AND g.subject_kind IN('ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT')),(SELECT MAX(g.finished_at_ms) FROM ops_org_governance_turns AS g WHERE g.subject_id=m.motion_id AND g.subject_kind IN('ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT')) FROM ops_org_orchestrator_motions AS m LEFT JOIN ops_org_proceedings AS p ON p.subject_id=m.motion_id AND p.scope='ORCHESTRATOR' ",
            $tail
        )
    };
}

const SELECT_OPEN_ORCHESTRATOR_MOTIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(orchestrator_motion_select!(
        "WHERE m.organization_id=?1 AND m.state='OPEN' ORDER BY m.opened_at_ms ASC,m.motion_id ASC LIMIT ?2"
    ))
    .as_str();
const SELECT_CLOSED_ORCHESTRATOR_MOTIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(orchestrator_motion_select!(
        "WHERE m.organization_id=?1 AND m.state='CLOSED' ORDER BY m.closed_at_ms DESC,m.motion_id ASC LIMIT ?2"
    ))
    .as_str();

macro_rules! orchestrator_selection_select {
    ($tail:literal) => {
        concat!(
            "SELECT s.selection_id,s.round,s.state,s.phase,s.outcome,s.not_selected_reason,s.void_reason,s.opened_at_ms,s.statements_deadline_ms,s.verification_deadline_ms,s.verification_started_at_ms,s.closed_at_ms,(SELECT MAX(st.recorded_at_ms) FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=s.selection_id),(SELECT MAX(j.recorded_at_ms) FROM ops_org_orchestrator_judgments AS j WHERE j.selection_id=s.selection_id),(SELECT MAX(g.dispatched_at_ms) FROM ops_org_governance_turns AS g WHERE g.subject_id=s.selection_id AND g.subject_kind='ORCHESTRATOR_STATEMENT'),(SELECT MAX(g.finished_at_ms) FROM ops_org_governance_turns AS g WHERE g.subject_id=s.selection_id AND g.subject_kind='ORCHESTRATOR_STATEMENT'),(SELECT MAX(g.dispatched_at_ms) FROM ops_org_governance_turns AS g JOIN ops_org_orchestrator_statements AS st ON st.turn_id=g.subject_id WHERE g.subject_kind='ORCHESTRATOR_VERDICT' AND st.selection_id=s.selection_id),(SELECT MAX(g.finished_at_ms) FROM ops_org_governance_turns AS g JOIN ops_org_orchestrator_statements AS st ON st.turn_id=g.subject_id WHERE g.subject_kind='ORCHESTRATOR_VERDICT' AND st.selection_id=s.selection_id) FROM ops_org_orchestrator_selections AS s ",
            $tail
        )
    };
}

const SELECT_OPEN_ORCHESTRATOR_SELECTIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(orchestrator_selection_select!(
        "WHERE s.organization_id=?1 AND s.state='OPEN' ORDER BY s.opened_at_ms ASC,s.selection_id ASC LIMIT ?2"
    ))
    .as_str();
const SELECT_CLOSED_ORCHESTRATOR_SELECTIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(orchestrator_selection_select!(
        "WHERE s.organization_id=?1 AND s.state='CLOSED' ORDER BY s.closed_at_ms DESC,s.selection_id ASC LIMIT ?2"
    ))
    .as_str();

const SELECT_PENDING_ORCHESTRATOR_REPLACEMENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.replacement_id,r.cause_kind,r.opened_at_ms,(SELECT MAX(s.closed_at_ms) FROM ops_org_orchestrator_selections AS s WHERE s.replacement_id=r.replacement_id) FROM ops_org_orchestrator_replacements AS r WHERE r.organization_id=?1 AND r.state='PENDING' AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_selections AS s WHERE s.replacement_id=r.replacement_id AND s.state='OPEN') AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions AS d WHERE d.replacement_id=r.replacement_id AND d.state='OPEN') ORDER BY r.opened_at_ms ASC,r.replacement_id ASC LIMIT ?2",
)
.as_str();

fn parse_req<T>(
    raw: &str,
    parse: fn(&str) -> Option<T>,
    label: &'static str,
) -> Result<T, OperationsError> {
    parse(raw).ok_or(OperationsError::Corrupt(label))
}

fn parse_opt<T>(
    raw: Option<&str>,
    parse: fn(&str) -> Option<T>,
    label: &'static str,
) -> Result<Option<T>, OperationsError> {
    raw.map(|value| parse_req(value, parse, label)).transpose()
}

fn query_mapped<T>(
    connection: &Connection,
    sql: &str,
    organization_id: OrganizationId,
    limit: i64,
    decode: impl FnMut(&Row<'_>) -> Result<T, OperationsError>,
) -> Result<Vec<T>, OperationsError> {
    let org = organization_id.into_uuid();
    let mut statement = connection.prepare(sql)?;
    let mut decode = decode;
    let rows = statement
        .query_map(params![org.as_bytes(), limit], |row| Ok(decode(row)))?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    rows.into_iter().collect()
}

fn decode_team_decision(
    row: &Row<'_>,
) -> Result<SituationBoardTeamOwnerDecisionRead, OperationsError> {
    let raw_kind: String = row.get(3)?;
    let raw_state: String = row.get(4)?;
    let raw_res: Option<String> = row.get(5)?;
    Ok(SituationBoardTeamOwnerDecisionRead {
        decision_id: decode_uuid(row.get(0)?)?,
        team_id: decode_uuid(row.get(1)?)?,
        team_name: require_non_empty(row.get(2)?, "situation board team decision name")?,
        kind: parse_req(&raw_kind, OwnerDecisionKind::parse, "owner decision kind")?,
        state: parse_req(
            &raw_state,
            OwnerDecisionState::parse,
            "owner decision state",
        )?,
        resolution: parse_opt(
            raw_res.as_deref(),
            OwnerResolution::parse,
            "owner resolution",
        )?,
        opened_at_ms: non_negative_ts(row.get(6)?, "owner decision opened_at")?,
        closed_at_ms: optional_non_negative_ts(row.get(7)?, "owner decision closed_at")?,
    })
}

fn decode_orchestrator_decision(
    row: &Row<'_>,
) -> Result<SituationBoardOrchestratorDecisionRead, OperationsError> {
    let raw_kind: String = row.get(1)?;
    let raw_cause: String = row.get(2)?;
    let raw_state: String = row.get(3)?;
    let raw_res: Option<String> = row.get(4)?;
    Ok(SituationBoardOrchestratorDecisionRead {
        decision_id: decode_uuid(row.get(0)?)?,
        kind: parse_req(
            &raw_kind,
            OrchestratorDecisionKind::parse,
            "orchestrator decision kind",
        )?,
        cause: parse_req(
            &raw_cause,
            OrchestratorDecisionCause::parse,
            "orchestrator decision cause",
        )?,
        state: parse_req(
            &raw_state,
            OwnerDecisionState::parse,
            "orchestrator decision state",
        )?,
        resolution: parse_opt(
            raw_res.as_deref(),
            OrchestratorResolution::parse,
            "orchestrator resolution",
        )?,
        opened_at_ms: non_negative_ts(row.get(5)?, "orchestrator decision opened_at")?,
        closed_at_ms: optional_non_negative_ts(row.get(6)?, "orchestrator decision closed_at")?,
    })
}

fn decode_team_motion(row: &Row<'_>) -> Result<SituationBoardTeamMotionRead, OperationsError> {
    let raw_kind: String = row.get(3)?;
    let raw_state: String = row.get(4)?;
    let raw_outcome: Option<String> = row.get(5)?;
    let raw_void: Option<String> = row.get(6)?;
    let raw_phase: Option<String> = row.get(10)?;
    let raw_void_cause: Option<String> = row.get(14)?;
    let opened_at_ms = non_negative_ts(row.get(7)?, "team motion opened_at")?;
    let closed_at_ms = optional_non_negative_ts(row.get(9)?, "team motion closed_at")?;
    let ballots_started = optional_non_negative_ts(row.get(13)?, "team motion ballots_started")?;
    let last_activity_at_ms = max_activity(
        opened_at_ms,
        &[
            closed_at_ms,
            ballots_started,
            optional_non_negative_ts(row.get(15)?, "team motion opinion ts")?,
            optional_non_negative_ts(row.get(16)?, "team motion ballot act ts")?,
            optional_non_negative_ts(row.get(17)?, "team motion ballot ts")?,
            optional_non_negative_ts(row.get(18)?, "team motion turn dispatched ts")?,
            optional_non_negative_ts(row.get(19)?, "team motion turn finished ts")?,
        ],
    );
    Ok(SituationBoardTeamMotionRead {
        motion_id: decode_uuid(row.get(0)?)?,
        team_id: decode_uuid(row.get(1)?)?,
        team_name: require_non_empty(row.get(2)?, "situation board motion team name")?,
        kind: parse_req(&raw_kind, MotionKind::parse, "team motion kind")?,
        state: parse_req(&raw_state, MotionState::parse, "team motion state")?,
        outcome: parse_opt(
            raw_outcome.as_deref(),
            MotionOutcome::parse,
            "motion outcome",
        )?,
        void_reason: parse_opt(raw_void.as_deref(), MotionVoidReason::parse, "motion void")?,
        opened_at_ms,
        deadline_at_ms: non_negative_ts(row.get(8)?, "team motion deadline")?,
        closed_at_ms,
        proceeding_phase: parse_opt(raw_phase.as_deref(), RecallPhase::parse, "proceeding phase")?,
        opinions_deadline_ms: optional_non_negative_ts(row.get(11)?, "opinions deadline")?,
        ballots_deadline_ms: optional_non_negative_ts(row.get(12)?, "ballots deadline")?,
        proceeding_void_cause: parse_opt(
            raw_void_cause.as_deref(),
            RecallVoidCause::parse,
            "proceeding void cause",
        )?,
        last_activity_at_ms,
    })
}

fn decode_successor_selection(
    row: &Row<'_>,
) -> Result<SituationBoardSuccessorSelectionRead, OperationsError> {
    let raw_state: String = row.get(4)?;
    let raw_phase: String = row.get(5)?;
    let raw_outcome: Option<String> = row.get(6)?;
    let raw_not_sel: Option<String> = row.get(7)?;
    let raw_void: Option<String> = row.get(8)?;
    let raw_override_void: Option<String> = row.get(9)?;
    let opened_at_ms = non_negative_ts(row.get(10)?, "successor selection opened_at")?;
    let verification_started =
        optional_non_negative_ts(row.get(13)?, "successor selection verification_started")?;
    let closed_at_ms = optional_non_negative_ts(row.get(14)?, "successor selection closed_at")?;
    let last_activity_at_ms = max_activity(
        opened_at_ms,
        &[
            verification_started,
            closed_at_ms,
            optional_non_negative_ts(row.get(15)?, "successor statement ts")?,
            optional_non_negative_ts(row.get(16)?, "successor judgment ts")?,
            optional_non_negative_ts(row.get(17)?, "successor turn dispatched ts")?,
            optional_non_negative_ts(row.get(18)?, "successor turn finished ts")?,
        ],
    );
    let effective_void = raw_override_void.as_deref().or(raw_void.as_deref());
    Ok(SituationBoardSuccessorSelectionRead {
        selection_id: decode_uuid(row.get(0)?)?,
        team_id: decode_uuid(row.get(1)?)?,
        team_name: require_non_empty(row.get(2)?, "situation board selection team name")?,
        round: non_negative_count(row.get(3)?, "successor selection round")?,
        state: parse_req(&raw_state, SelectionState::parse, "selection state")?,
        phase: parse_req(&raw_phase, SelectionPhase::parse, "selection phase")?,
        outcome: parse_opt(
            raw_outcome.as_deref(),
            SelectionOutcome::parse,
            "selection outcome",
        )?,
        not_selected_reason: parse_opt(
            raw_not_sel.as_deref(),
            SelectionNotSelectedReason::parse,
            "selection not_selected_reason",
        )?,
        void_reason: parse_opt(
            effective_void,
            SelectionVoidReason::parse,
            "selection void_reason",
        )?,
        opened_at_ms,
        statements_deadline_ms: non_negative_ts(row.get(11)?, "statements deadline")?,
        verification_deadline_ms: non_negative_ts(row.get(12)?, "verification deadline")?,
        closed_at_ms,
        last_activity_at_ms,
    })
}

fn decode_orchestrator_motion(
    row: &Row<'_>,
) -> Result<SituationBoardOrchestratorMotionRead, OperationsError> {
    let raw_state: String = row.get(1)?;
    let raw_outcome: Option<String> = row.get(2)?;
    let raw_void: Option<String> = row.get(3)?;
    let raw_phase: Option<String> = row.get(6)?;
    let raw_void_cause: Option<String> = row.get(10)?;
    let opened_at_ms = non_negative_ts(row.get(4)?, "orchestrator motion opened_at")?;
    let closed_at_ms = optional_non_negative_ts(row.get(5)?, "orchestrator motion closed_at")?;
    let ballots_started =
        optional_non_negative_ts(row.get(9)?, "orchestrator motion ballots_started")?;
    let last_activity_at_ms = max_activity(
        opened_at_ms,
        &[
            closed_at_ms,
            ballots_started,
            optional_non_negative_ts(row.get(11)?, "orchestrator opinion ts")?,
            optional_non_negative_ts(row.get(12)?, "orchestrator ballot act ts")?,
            optional_non_negative_ts(row.get(13)?, "orchestrator motion turn dispatched")?,
            optional_non_negative_ts(row.get(14)?, "orchestrator motion turn finished")?,
        ],
    );
    Ok(SituationBoardOrchestratorMotionRead {
        motion_id: decode_uuid(row.get(0)?)?,
        state: parse_req(&raw_state, MotionState::parse, "orchestrator motion state")?,
        outcome: parse_opt(
            raw_outcome.as_deref(),
            OrchestratorMotionOutcome::parse,
            "orchestrator motion outcome",
        )?,
        void_reason: parse_opt(
            raw_void.as_deref(),
            OrchestratorVoidReason::parse,
            "orchestrator motion void_reason",
        )?,
        opened_at_ms,
        closed_at_ms,
        proceeding_phase: parse_opt(raw_phase.as_deref(), RecallPhase::parse, "proceeding phase")?,
        opinions_deadline_ms: optional_non_negative_ts(row.get(7)?, "opinions deadline")?,
        ballots_deadline_ms: optional_non_negative_ts(row.get(8)?, "ballots deadline")?,
        proceeding_void_cause: parse_opt(
            raw_void_cause.as_deref(),
            RecallVoidCause::parse,
            "proceeding void cause",
        )?,
        last_activity_at_ms,
    })
}

fn decode_orchestrator_selection(
    row: &Row<'_>,
) -> Result<SituationBoardOrchestratorSelectionRead, OperationsError> {
    let raw_state: String = row.get(2)?;
    let raw_phase: String = row.get(3)?;
    let raw_outcome: Option<String> = row.get(4)?;
    let raw_not_sel: Option<String> = row.get(5)?;
    let raw_void: Option<String> = row.get(6)?;
    let opened_at_ms = non_negative_ts(row.get(7)?, "orchestrator selection opened_at")?;
    let verification_started =
        optional_non_negative_ts(row.get(10)?, "orchestrator selection verification_started")?;
    let closed_at_ms = optional_non_negative_ts(row.get(11)?, "orchestrator selection closed_at")?;
    let last_activity_at_ms = max_activity(
        opened_at_ms,
        &[
            verification_started,
            closed_at_ms,
            optional_non_negative_ts(row.get(12)?, "orchestrator statement ts")?,
            optional_non_negative_ts(row.get(13)?, "orchestrator judgment ts")?,
            optional_non_negative_ts(row.get(14)?, "orchestrator stmt turn dispatched")?,
            optional_non_negative_ts(row.get(15)?, "orchestrator stmt turn finished")?,
            optional_non_negative_ts(row.get(16)?, "orchestrator verdict turn dispatched")?,
            optional_non_negative_ts(row.get(17)?, "orchestrator verdict turn finished")?,
        ],
    );
    Ok(SituationBoardOrchestratorSelectionRead {
        selection_id: decode_uuid(row.get(0)?)?,
        round: non_negative_count(row.get(1)?, "orchestrator selection round")?,
        state: parse_req(
            &raw_state,
            SelectionState::parse,
            "orchestrator selection state",
        )?,
        phase: parse_req(
            &raw_phase,
            SelectionPhase::parse,
            "orchestrator selection phase",
        )?,
        outcome: parse_opt(
            raw_outcome.as_deref(),
            SelectionOutcome::parse,
            "orchestrator selection outcome",
        )?,
        not_selected_reason: parse_opt(
            raw_not_sel.as_deref(),
            OrchestratorNotSelectedReason::parse,
            "orchestrator selection not_selected_reason",
        )?,
        void_reason: parse_opt(
            raw_void.as_deref(),
            OrchestratorVoidReason::parse,
            "orchestrator selection void_reason",
        )?,
        opened_at_ms,
        statements_deadline_ms: non_negative_ts(row.get(8)?, "statements deadline")?,
        verification_deadline_ms: non_negative_ts(row.get(9)?, "verification deadline")?,
        closed_at_ms,
        last_activity_at_ms,
    })
}

fn decode_orchestrator_replacement(
    row: &Row<'_>,
) -> Result<SituationBoardOrchestratorReplacementRead, OperationsError> {
    let raw_cause: String = row.get(1)?;
    let opened_at_ms = non_negative_ts(row.get(2)?, "orchestrator replacement opened_at")?;
    let latest_closed =
        optional_non_negative_ts(row.get(3)?, "orchestrator replacement selection closed_at")?;
    Ok(SituationBoardOrchestratorReplacementRead {
        replacement_id: decode_uuid(row.get(0)?)?,
        cause_kind: parse_req(
            &raw_cause,
            ReplacementCauseKind::parse,
            "orchestrator replacement cause",
        )?,
        opened_at_ms,
        last_activity_at_ms: max_activity(opened_at_ms, &[latest_closed]),
    })
}

struct OpenClosedSpec<T> {
    open_sql: &'static str,
    closed_sql: &'static str,
    closed_limit: usize,
    decode: fn(&Row<'_>) -> Result<T, OperationsError>,
}

fn load_open_and_closed<T>(
    connection: &Connection,
    organization_id: OrganizationId,
    active_limit: i64,
    active_count: &mut usize,
    spec: &OpenClosedSpec<T>,
) -> Result<Vec<T>, OperationsError> {
    let mut open = query_mapped(
        connection,
        spec.open_sql,
        organization_id,
        active_limit,
        spec.decode,
    )?;
    account_active(active_count, open.len())?;
    let mut closed = query_mapped(
        connection,
        spec.closed_sql,
        organization_id,
        query_limit(spec.closed_limit)?,
        spec.decode,
    )?;
    open.append(&mut closed);
    Ok(open)
}

pub(super) fn load(
    connection: &Connection,
    organization_id: OrganizationId,
    active_limit: i64,
    active_count: &mut usize,
) -> Result<GovernanceReadBundle, OperationsError> {
    let team_owner_decisions = load_open_and_closed(
        connection,
        organization_id,
        active_limit,
        active_count,
        &OpenClosedSpec {
            open_sql: SELECT_OPEN_TEAM_DECISIONS_SQL,
            closed_sql: SELECT_CLOSED_TEAM_DECISIONS_SQL,
            closed_limit: RECENT_CLOSED_DECISIONS_LIMIT,
            decode: decode_team_decision,
        },
    )?;
    let orchestrator_decisions = load_open_and_closed(
        connection,
        organization_id,
        active_limit,
        active_count,
        &OpenClosedSpec {
            open_sql: SELECT_OPEN_ORCHESTRATOR_DECISIONS_SQL,
            closed_sql: SELECT_CLOSED_ORCHESTRATOR_DECISIONS_SQL,
            closed_limit: RECENT_CLOSED_DECISIONS_LIMIT,
            decode: decode_orchestrator_decision,
        },
    )?;
    let team_motions = load_open_and_closed(
        connection,
        organization_id,
        active_limit,
        active_count,
        &OpenClosedSpec {
            open_sql: SELECT_OPEN_TEAM_MOTIONS_SQL,
            closed_sql: SELECT_CLOSED_TEAM_MOTIONS_SQL,
            closed_limit: RECENT_CLOSED_PROCEDURES_LIMIT,
            decode: decode_team_motion,
        },
    )?;
    let successor_selections = load_open_and_closed(
        connection,
        organization_id,
        active_limit,
        active_count,
        &OpenClosedSpec {
            open_sql: SELECT_OPEN_SUCCESSOR_SELECTIONS_SQL,
            closed_sql: SELECT_CLOSED_SUCCESSOR_SELECTIONS_SQL,
            closed_limit: RECENT_CLOSED_PROCEDURES_LIMIT,
            decode: decode_successor_selection,
        },
    )?;
    let orchestrator_motions = load_open_and_closed(
        connection,
        organization_id,
        active_limit,
        active_count,
        &OpenClosedSpec {
            open_sql: SELECT_OPEN_ORCHESTRATOR_MOTIONS_SQL,
            closed_sql: SELECT_CLOSED_ORCHESTRATOR_MOTIONS_SQL,
            closed_limit: RECENT_CLOSED_PROCEDURES_LIMIT,
            decode: decode_orchestrator_motion,
        },
    )?;
    let orchestrator_selections = load_open_and_closed(
        connection,
        organization_id,
        active_limit,
        active_count,
        &OpenClosedSpec {
            open_sql: SELECT_OPEN_ORCHESTRATOR_SELECTIONS_SQL,
            closed_sql: SELECT_CLOSED_ORCHESTRATOR_SELECTIONS_SQL,
            closed_limit: RECENT_CLOSED_PROCEDURES_LIMIT,
            decode: decode_orchestrator_selection,
        },
    )?;
    let pending_orchestrator_replacements = query_mapped(
        connection,
        SELECT_PENDING_ORCHESTRATOR_REPLACEMENTS_SQL,
        organization_id,
        active_limit,
        decode_orchestrator_replacement,
    )?;
    account_active(active_count, pending_orchestrator_replacements.len())?;
    Ok(GovernanceReadBundle {
        team_owner_decisions,
        orchestrator_decisions,
        team_motions,
        successor_selections,
        orchestrator_motions,
        orchestrator_selections,
        pending_orchestrator_replacements,
    })
}
