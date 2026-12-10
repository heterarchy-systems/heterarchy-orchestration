//! Recording a DISPATCHED turn's result in one transaction: the store
//! checks the raw reply against the turn's own token, parses it through
//! the pure policy parsers, runs the mechanical check, writes the act and
//! finishes the turn. A result that arrives after its phase is dropped and
//! its turn cancelled; the executor never supplies parsed fields.

use heterarchy_orchestration_policy::organization_governance::succession::{
    CitableRecords, MAX_STATEMENT_CITATIONS, StatementCheck, StatementReply, check_statement,
    judge_criteria, parse_statement_reply, parse_verdict_reply,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::OperationsError;
use crate::pg_db::{Transaction, params};

use super::super::super::types::OrganizationError;
use super::turns::{TurnRow, finish, live_phase, load_turn, release_row, require_failure_code};
use super::types::{
    Criterion, DispatchedTurn, Judgment, StatementInvalidReason, StatementState, TurnFailure,
    TurnRecorded, TurnScope, TurnState, TurnSubjectKind,
};

const MISSION_OF_TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT CASE WHEN EXISTS(SELECT 1 FROM ops_org_missions WHERE mission_id=?3 AND organization_id=?1 AND team_id=?2) THEN 1 ELSE 0 END",
)
.as_str();
const OBLIGATION_OF_TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT CASE WHEN EXISTS(SELECT 1 FROM ops_org_mission_obligations AS o JOIN ops_org_mission_plans AS p ON p.plan_id=o.plan_id WHERE o.obligation_id=?3 AND p.organization_id=?1 AND p.team_id=?2) THEN 1 ELSE 0 END",
)
.as_str();
const INSERT_STATEMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_successor_statements(selection_id,participation_id,organization_id,turn_id,state,invalid_reason,decline_reason,goal,plan,risks,handover,citations,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
)
.as_str();
const INSERT_JUDGMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_successor_judgments(statement_turn_id,criterion,selection_id,organization_id,verdict_turn_id,verifier_participation_id,judgment,evidence,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
)
.as_str();
const INSERT_ROUND_STATEMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_statements(selection_id,participation_id,organization_id,turn_id,state,invalid_reason,decline_reason,goal,plan,risks,handover,citations,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
)
.as_str();
const INSERT_ROUND_JUDGMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_judgments(statement_turn_id,criterion,selection_id,organization_id,verdict_turn_id,verifier_participation_id,judgment,evidence,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
)
.as_str();

/// The stored turn a handle names, while it is still DISPATCHED to the
/// handle's run with the handle's token.
fn still_dispatched(
    tx: &Transaction<'_>,
    turn: DispatchedTurn,
) -> Result<Option<TurnRow>, OperationsError> {
    let DispatchedTurn {
        turn_id,
        run_id,
        token,
        ..
    } = turn;
    let row =
        load_turn(tx, turn_id)?.ok_or(OperationsError::Corrupt("organization governance turn"))?;
    Ok((row.state == TurnState::Dispatched
        && row.run_id == Some(run_id)
        && row.token.as_deref() == Some(token.as_str()))
    .then_some(row))
}

/// The stored turn of one of `kinds` a handle names, while it is still
/// DISPATCHED to the handle's run and its phase still runs; a late one is
/// cancelled.
pub(in crate::organization::governance) fn live_dispatched(
    tx: &Transaction<'_>,
    turn: DispatchedTurn,
    kinds: &[TurnSubjectKind],
    now_ms: i64,
) -> Result<Option<TurnRow>, OrganizationError> {
    if !kinds.contains(&turn.subject_kind) {
        return Err(OrganizationError::InvalidInput("governance turn kind"));
    }
    let Some(row) = still_dispatched(tx, turn)? else {
        return Ok(None);
    };
    if !live_phase(tx, &row, now_ms)? {
        finish(
            tx,
            row.turn_id,
            TurnState::Dispatched,
            TurnState::Cancelled,
            None,
            None,
            now_ms,
        )?;
        return Ok(None);
    }
    Ok(Some(row))
}

/// The selection (or round) of a statement or verifier turn.
fn selection_of(turn: &TurnRow) -> Result<Uuid, OperationsError> {
    match turn.scope {
        TurnScope::Selection(selection_id) | TurnScope::OrchestratorSelection(selection_id) => {
            Ok(selection_id)
        }
        TurnScope::Motion(_) | TurnScope::OrchestratorMotion(_) => {
            Err(OperationsError::Corrupt("organization governance turn"))
        }
    }
}

/// SHA-256, the digest of every Organization request payload, over a
/// governance turn's prompt or raw reply.
pub(in crate::organization::governance) fn turn_text_digest(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

/// The cited ids of the missions and obligations of the Team the turn
/// carries: a member's Team, or the Team an Orchestrator candidate leads.
fn citable(
    tx: &Transaction<'_>,
    turn: &TurnRow,
    citations: &[u128],
) -> Result<(Vec<u128>, Vec<u128>), OperationsError> {
    let mut missions = Vec::new();
    let mut obligations = Vec::new();
    if citations.len() > MAX_STATEMENT_CITATIONS {
        return Ok((missions, obligations));
    }
    let organization = turn.organization_id.into_uuid();
    for citation in citations {
        let cited = Uuid::from_u128(*citation);
        let ids = params![
            organization.as_bytes(),
            turn.team_id.as_bytes(),
            cited.as_bytes()
        ];
        if tx.query_row(MISSION_OF_TEAM_SQL, ids, |row| row.get::<_, i64>(0))? == 1 {
            missions.push(*citation);
        }
        if tx.query_row(OBLIGATION_OF_TEAM_SQL, ids, |row| row.get::<_, i64>(0))? == 1 {
            obligations.push(*citation);
        }
    }
    Ok((missions, obligations))
}

/// The statement row of one result.
struct StatementAct<'a> {
    state: StatementState,
    invalid_reason: Option<StatementInvalidReason>,
    reply: Option<&'a StatementReply>,
}

impl StatementAct<'_> {
    const fn invalid(reason: StatementInvalidReason) -> Self {
        Self {
            state: StatementState::Invalid,
            invalid_reason: Some(reason),
            reply: None,
        }
    }
}

fn insert_statement(
    tx: &Transaction<'_>,
    turn: &TurnRow,
    act: &StatementAct<'_>,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let valid = act.state == StatementState::Valid;
    let sections = act
        .reply
        .and_then(|reply| reply.sections.as_ref())
        .filter(|_| valid);
    let [goal, plan, risks, handover] = sections.map_or([None; 4], |sections| {
        [
            Some(sections.goal.trim()),
            Some(sections.plan.trim()),
            Some(sections.risks.trim()),
            Some(sections.handover.trim()),
        ]
    });
    let decline_reason = act
        .reply
        .filter(|_| act.state == StatementState::Declined)
        .and_then(|reply| reply.decline_reason.as_deref())
        .map(str::trim);
    let citations = act.reply.filter(|_| valid).map(|reply| {
        reply
            .citations
            .iter()
            .map(|id| Uuid::from_u128(*id).to_string())
            .collect::<Vec<_>>()
            .join(",")
    });
    let sql = if turn.subject_kind == TurnSubjectKind::OrchestratorStatement {
        INSERT_ROUND_STATEMENT_SQL
    } else {
        INSERT_STATEMENT_SQL
    };
    tx.execute(
        sql,
        params![
            selection_of(turn)?.as_bytes(),
            turn.actor.participation_id.into_uuid().as_bytes(),
            turn.organization_id.into_uuid().as_bytes(),
            turn.turn_id.as_bytes(),
            act.state.as_str(),
            act.invalid_reason.map(StatementInvalidReason::as_str),
            decline_reason,
            goal,
            plan,
            risks,
            handover,
            citations,
            now_ms,
        ],
    )?;
    Ok(())
}

/// Record a statement turn's raw reply as its act, in one transaction
/// with the turn's terminal state: COMPLETED with the checked statement,
/// or MALFORMED with an INVALID statement when the reply does not parse or
/// does not carry the turn's token.
pub(super) fn record_statement(
    tx: &Transaction<'_>,
    turn: DispatchedTurn,
    reply: &str,
    now_ms: i64,
) -> Result<TurnRecorded, OrganizationError> {
    let kinds = [
        TurnSubjectKind::SuccessorStatement,
        TurnSubjectKind::OrchestratorStatement,
    ];
    let Some(row) = live_dispatched(tx, turn, &kinds, now_ms)? else {
        return Ok(TurnRecorded::Dropped);
    };
    let digest = turn_text_digest(reply);
    let token = row.token.as_deref().unwrap_or_default();
    let (state, code) = match parse_statement_reply(reply, token) {
        Err(defect) => {
            let act = StatementAct::invalid(StatementInvalidReason::MalformedReply);
            insert_statement(tx, &row, &act, now_ms)?;
            (TurnState::Malformed, Some(defect.code()))
        }
        Ok(parsed) => {
            let (missions, obligations) = citable(tx, &row, &parsed.citations)?;
            let citable = CitableRecords {
                missions: &missions,
                obligations: &obligations,
            };
            let act = match check_statement(&parsed, citable) {
                StatementCheck::Valid => StatementAct {
                    state: StatementState::Valid,
                    invalid_reason: None,
                    reply: Some(&parsed),
                },
                StatementCheck::Declined => StatementAct {
                    state: StatementState::Declined,
                    invalid_reason: None,
                    reply: Some(&parsed),
                },
                StatementCheck::Invalid(defect) => {
                    StatementAct::invalid(StatementInvalidReason::from_policy(defect))
                }
            };
            insert_statement(tx, &row, &act, now_ms)?;
            (TurnState::Completed, None)
        }
    };
    finish(
        tx,
        row.turn_id,
        TurnState::Dispatched,
        state,
        Some(&digest),
        code,
        now_ms,
    )?;
    Ok(TurnRecorded::Recorded)
}

/// Record a verifier turn's raw reply as four judgments, in one
/// transaction with the turn's terminal state. Lines carrying another
/// token are inert; the turn is MALFORMED, every criterion UNOBSERVED,
/// only when no line carries the turn's token.
pub(super) fn record_verdict(
    tx: &Transaction<'_>,
    turn: DispatchedTurn,
    reply: &str,
    now_ms: i64,
) -> Result<TurnRecorded, OrganizationError> {
    let kinds = [
        TurnSubjectKind::SuccessorVerdict,
        TurnSubjectKind::OrchestratorVerdict,
    ];
    let Some(row) = live_dispatched(tx, turn, &kinds, now_ms)? else {
        return Ok(TurnRecorded::Dropped);
    };
    let sql = if row.subject_kind == TurnSubjectKind::OrchestratorVerdict {
        INSERT_ROUND_JUDGMENT_SQL
    } else {
        INSERT_JUDGMENT_SQL
    };
    let selection_id = selection_of(&row)?;
    let digest = turn_text_digest(reply);
    let token = row.token.as_deref().unwrap_or_default();
    let parsed = parse_verdict_reply(reply, token);
    let reports = parsed.as_deref().unwrap_or_default();
    let (state, code) = match &parsed {
        Ok(_) => (TurnState::Completed, None),
        Err(defect) => (TurnState::Malformed, Some(defect.code())),
    };
    for observation in judge_criteria(reports) {
        tx.execute(
            sql,
            params![
                row.subject_id.as_bytes(),
                Criterion::from_policy(observation.criterion).as_str(),
                selection_id.as_bytes(),
                row.organization_id.into_uuid().as_bytes(),
                row.turn_id.as_bytes(),
                row.actor.participation_id.into_uuid().as_bytes(),
                Judgment::from_policy(observation.judgment).as_str(),
                observation.evidence,
                now_ms,
            ],
        )?;
    }
    finish(
        tx,
        row.turn_id,
        TurnState::Dispatched,
        state,
        Some(&digest),
        code,
        now_ms,
    )?;
    Ok(TurnRecorded::Recorded)
}

/// A failed runner call of a DISPATCHED turn. A dispatched turn cannot be
/// skipped.
/// Release a DISPATCHED turn whose run never started back to PENDING; a
/// turn no longer DISPATCHED to the handle's run is left alone.
pub(super) fn release(
    tx: &Transaction<'_>,
    turn: DispatchedTurn,
    code: &str,
    now_ms: i64,
) -> Result<TurnRecorded, OrganizationError> {
    require_failure_code(code)?;
    match still_dispatched(tx, turn)? {
        Some(row) => {
            release_row(tx, row.turn_id, code, now_ms)?;
            Ok(TurnRecorded::Recorded)
        }
        None => Ok(TurnRecorded::Dropped),
    }
}

pub(super) fn record_failure(
    tx: &Transaction<'_>,
    turn: DispatchedTurn,
    failure: &TurnFailure,
    now_ms: i64,
) -> Result<TurnRecorded, OrganizationError> {
    let code = match failure {
        TurnFailure::Failed { code } => code,
        TurnFailure::Skipped { code } => {
            require_failure_code(code)?;
            return Err(OrganizationError::InvalidInput(
                "a dispatched governance turn cannot be skipped",
            ));
        }
    };
    require_failure_code(code)?;
    match still_dispatched(tx, turn)? {
        Some(row) => {
            finish(
                tx,
                row.turn_id,
                TurnState::Dispatched,
                TurnState::Failed,
                None,
                Some(code),
                now_ms,
            )?;
            Ok(TurnRecorded::Recorded)
        }
        None => Ok(TurnRecorded::Dropped),
    }
}
