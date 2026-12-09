//! Governance turns: planning the turns a phase needs, claiming one for a
//! runner call with a fresh token, skipping one that cannot run, and the
//! boot sweep, all in short transactions; the runner call itself happens
//! between them, and `acts` records its result.

use heterarchy_orchestration_policy::organization_governance::succession::{
    MAX_TURN_ATTEMPTS, MAX_TURNS_IN_FLIGHT,
};
use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};

use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::projection::count;
use super::super::types::MotionParticipant;
use super::projection::statement_by_turn;
use super::selection::{OpenSelection, open_selection};
use super::types::{
    ClaimOutcome, DispatchedTurn, PendingTurn, SelectionPhase, StatementUnderReview, TurnDispatch,
    TurnRecorded, TurnState, TurnSubjectKind,
};

const TURN_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT g.organization_id,g.team_id,g.selection_id,g.subject_kind,g.subject_id,g.actor_participation_id,g.actor_profile_id,g.attempt,g.state,g.token,g.run_id,g.profile_revision,g.engine,g.model,g.prompt_digest FROM ops_org_governance_turns AS g WHERE g.turn_id=?1",
)
.as_str();
const IN_FLIGHT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_governance_turns WHERE state=?1",
)
.as_str();
const CLAIM_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='DISPATCHED',profile_revision=?2,engine=?3,model=?4,run_id=?5,token=?6,prompt_digest=?7,dispatched_at_ms=MAX(created_at_ms,?8) WHERE turn_id=?1 AND state='PENDING'",
)
.as_str();
const FINISH_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state=?2,reply_digest=?3,failure_code=?4,finished_at_ms=MAX(created_at_ms,?5) WHERE turn_id=?1 AND state=?6",
)
.as_str();
const CANCEL_WAITING_KIND_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='CANCELLED',finished_at_ms=MAX(created_at_ms,?3) WHERE selection_id=?1 AND subject_kind=?2 AND state IN('PENDING','DISPATCHED')",
)
.as_str();
const CANCEL_WAITING_ALL_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='CANCELLED',finished_at_ms=MAX(created_at_ms,?2) WHERE selection_id=?1 AND state IN('PENDING','DISPATCHED')",
)
.as_str();
const DISPATCHED_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,run_id FROM ops_org_governance_turns WHERE state='DISPATCHED' ORDER BY turn_id",
)
.as_str();
const LOSE_DISPATCHED_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='LOST',finished_at_ms=MAX(created_at_ms,?1) WHERE state='DISPATCHED'",
)
.as_str();
const STATEMENT_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT sm.participation_id,p.agent_profile_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='SUCCESSOR_STATEMENT' AND g.subject_id=sm.selection_id AND g.actor_participation_id=sm.participation_id ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='SUCCESSOR_STATEMENT' AND g.subject_id=sm.selection_id AND g.actor_participation_id=sm.participation_id ORDER BY g.attempt DESC LIMIT 1) FROM ops_org_successor_selection_members AS sm JOIN ops_org_successor_selections AS s ON s.selection_id=sm.selection_id JOIN ops_team_members AS t ON t.workspace_id=s.organization_id AND t.team_id=s.team_id AND t.participation_id=sm.participation_id AND t.state='JOINED' AND t.joined_at_ms=sm.joined_at_ms JOIN ops_workspace_participations AS p ON p.workspace_id=sm.organization_id AND p.participation_id=sm.participation_id WHERE sm.selection_id=?1 AND sm.disqualified_reason IS NULL AND NOT EXISTS(SELECT 1 FROM ops_org_successor_statements AS st WHERE st.selection_id=sm.selection_id AND st.participation_id=sm.participation_id) ORDER BY sm.participation_id",
)
.as_str();
/// VALID statements of a COMPLETED turn whose candidate is still the same
/// JOINED member and that have no judgments yet.
const VERDICT_NEEDS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT st.turn_id,(SELECT g.attempt FROM ops_org_governance_turns AS g WHERE g.subject_kind='SUCCESSOR_VERDICT' AND g.subject_id=st.turn_id AND g.actor_participation_id=?2 ORDER BY g.attempt DESC LIMIT 1),(SELECT g.state FROM ops_org_governance_turns AS g WHERE g.subject_kind='SUCCESSOR_VERDICT' AND g.subject_id=st.turn_id AND g.actor_participation_id=?2 ORDER BY g.attempt DESC LIMIT 1) FROM ops_org_successor_statements AS st JOIN ops_org_governance_turns AS sg ON sg.turn_id=st.turn_id AND sg.state='COMPLETED' JOIN ops_org_successor_selection_members AS sm ON sm.selection_id=st.selection_id AND sm.participation_id=st.participation_id JOIN ops_team_members AS t ON t.workspace_id=st.organization_id AND t.team_id=?3 AND t.participation_id=st.participation_id AND t.state='JOINED' AND t.joined_at_ms=sm.joined_at_ms WHERE st.selection_id=?1 AND st.state='VALID' AND NOT EXISTS(SELECT 1 FROM ops_org_successor_judgments AS j WHERE j.statement_turn_id=st.turn_id) ORDER BY st.turn_id",
)
.as_str();
const INSERT_TURN_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_governance_turns(turn_id,organization_id,team_id,selection_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,state,created_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'PENDING',?10)",
)
.as_str();
const PENDING_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt FROM ops_org_governance_turns WHERE selection_id=?1 AND state='PENDING' ORDER BY created_at_ms,turn_id",
)
.as_str();
const START_VERIFICATION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_successor_selections SET phase='VERIFICATION',verification_started_at_ms=MAX(opened_at_ms,?2) WHERE selection_id=?1 AND state='OPEN' AND phase='STATEMENTS'",
)
.as_str();
const LABEL: &str = "organization governance turn";

/// The runner facts a DISPATCHED turn stored.
#[derive(PartialEq, Eq)]
struct StoredDispatch {
    profile_revision: Option<i64>,
    engine: Option<String>,
    model: Option<String>,
    prompt_digest: Option<Vec<u8>>,
}

/// One stored successor turn's identity, state and dispatch.
pub(super) struct TurnRow {
    pub(super) turn_id: Uuid,
    pub(super) organization_id: OrganizationId,
    pub(super) team_id: Uuid,
    pub(super) selection_id: Uuid,
    pub(super) subject_kind: TurnSubjectKind,
    pub(super) subject_id: Uuid,
    pub(super) actor: MotionParticipant,
    pub(super) attempt: u64,
    pub(super) state: TurnState,
    pub(super) token: Option<String>,
    pub(super) run_id: Option<Uuid>,
    dispatch: StoredDispatch,
}

fn decode_turn_row(turn_id: Uuid, row: &crate::pg_db::Row<'_>) -> Result<TurnRow, OperationsError> {
    let organization = decode_uuid(row.get(0)?)?;
    let selection: Option<Vec<u8>> = row.get(2)?;
    let run: Option<Vec<u8>> = row.get(10)?;
    Ok(TurnRow {
        turn_id,
        organization_id: OrganizationId::from_uuid(organization)
            .map_err(|_| OperationsError::Corrupt(LABEL))?,
        team_id: decode_uuid(row.get(1)?)?,
        selection_id: decode_uuid(selection.ok_or(OperationsError::Corrupt(LABEL))?)?,
        subject_kind: TurnSubjectKind::decode(&row.get::<_, String>(3)?)?,
        subject_id: decode_uuid(row.get(4)?)?,
        actor: MotionParticipant {
            participation_id: decode_participation(row.get(5)?)?,
            profile_id: decode_profile(row.get(6)?)?,
        },
        attempt: count(row, 7, LABEL)?,
        state: TurnState::decode(&row.get::<_, String>(8)?)?,
        token: row.get(9)?,
        run_id: run.map(decode_uuid).transpose()?,
        dispatch: StoredDispatch {
            profile_revision: row.get(11)?,
            engine: row.get(12)?,
            model: row.get(13)?,
            prompt_digest: row.get(14)?,
        },
    })
}

/// A successor governance turn; every turn this slice plans is one.
pub(super) fn load_turn(
    connection: &Connection,
    turn_id: Uuid,
) -> Result<Option<TurnRow>, OperationsError> {
    connection
        .query_row(TURN_SQL, params![turn_id.as_bytes()], |row| {
            Ok(decode_turn_row(turn_id, row))
        })
        .optional()?
        .transpose()
}

/// The turn's selection when the turn's phase is still running at `now_ms`.
pub(super) fn live_phase(
    connection: &Connection,
    turn: &TurnRow,
    now_ms: i64,
) -> Result<Option<OpenSelection>, OperationsError> {
    let Some(selection) = open_selection(connection, turn.organization_id, turn.team_id)? else {
        return Ok(None);
    };
    let (phase, deadline) = match turn.subject_kind {
        TurnSubjectKind::SuccessorStatement => {
            (SelectionPhase::Statements, selection.statements_deadline_ms)
        }
        TurnSubjectKind::SuccessorVerdict => (
            SelectionPhase::Verification,
            selection.verification_deadline_ms,
        ),
    };
    Ok((selection.selection_id == turn.selection_id
        && selection.phase == phase
        && now_ms < deadline)
        .then_some(selection))
}

pub(super) fn finish(
    tx: &Transaction<'_>,
    turn_id: Uuid,
    from: TurnState,
    to: TurnState,
    reply_digest: Option<&[u8; 32]>,
    failure_code: Option<&str>,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let changed = tx.execute(
        FINISH_SQL,
        params![
            turn_id.as_bytes(),
            to.as_str(),
            reply_digest.map(|digest| digest.to_vec()),
            failure_code,
            now_ms,
            from.as_str(),
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

/// Cancel the waiting turns of a selection, of one kind or of every kind.
pub(super) fn cancel_waiting(
    tx: &Transaction<'_>,
    selection_id: Uuid,
    kind: Option<TurnSubjectKind>,
    now_ms: i64,
) -> Result<(), OperationsError> {
    match kind {
        Some(kind) => tx.execute(
            CANCEL_WAITING_KIND_SQL,
            params![selection_id.as_bytes(), kind.as_str(), now_ms],
        )?,
        None => tx.execute(
            CANCEL_WAITING_ALL_SQL,
            params![selection_id.as_bytes(), now_ms],
        )?,
    };
    Ok(())
}

/// The next attempt a subject needs, from its latest attempt and state.
fn next_attempt(latest: Option<(u64, TurnState)>) -> Option<u64> {
    match latest {
        None => Some(1),
        Some((attempt, TurnState::Failed | TurnState::Lost)) if attempt < MAX_TURN_ATTEMPTS => {
            Some(attempt + 1)
        }
        Some(_) => None,
    }
}

fn latest(
    attempt: Option<i64>,
    state: Option<String>,
) -> Result<Option<(u64, TurnState)>, OperationsError> {
    match (attempt, state) {
        (Some(attempt), Some(state)) => Ok(Some((
            u64::try_from(attempt)
                .map_err(|_| OperationsError::Corrupt("organization governance turn"))?,
            TurnState::decode(&state)?,
        ))),
        (None, None) => Ok(None),
        _ => Err(OperationsError::Corrupt(LABEL)),
    }
}

/// A turn to insert: subject, actor and attempt.
struct NewTurn {
    kind: TurnSubjectKind,
    subject_id: Uuid,
    actor: MotionParticipant,
    attempt: u64,
}

fn insert_turn(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
    turn: &NewTurn,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let turn_id = Uuid::new_v5(
        &selection.selection_id,
        format!(
            "governance-turn:{}:{}:{}:{}",
            turn.kind.as_str(),
            turn.subject_id,
            turn.actor.participation_id.into_uuid(),
            turn.attempt
        )
        .as_bytes(),
    );
    tx.execute(
        INSERT_TURN_SQL,
        params![
            turn_id.as_bytes(),
            selection.organization_id.into_uuid().as_bytes(),
            selection.team_id.as_bytes(),
            selection.selection_id.as_bytes(),
            turn.kind.as_str(),
            turn.subject_id.as_bytes(),
            turn.actor.participation_id.into_uuid().as_bytes(),
            turn.actor.profile_id.into_uuid().as_bytes(),
            signed(turn.attempt)?,
            now_ms,
        ],
    )?;
    Ok(())
}

/// Statement turns still needed: a first attempt for every qualified,
/// still JOINED member without a statement, a retry after a failure.
/// `None` once no member waits for anything.
fn statement_needs(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
) -> Result<(Vec<NewTurn>, bool), OperationsError> {
    let mut statement = tx.prepare(STATEMENT_NEEDS_SQL)?;
    let rows = statement
        .query_map(params![selection.selection_id.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut needs = Vec::new();
    let mut waiting = false;
    for (participation, profile, attempt, state) in rows {
        let latest = latest(attempt, state)?;
        waiting |= matches!(
            latest,
            Some((_, TurnState::Pending | TurnState::Dispatched))
        );
        if let Some(attempt) = next_attempt(latest) {
            needs.push(NewTurn {
                kind: TurnSubjectKind::SuccessorStatement,
                subject_id: selection.selection_id,
                actor: MotionParticipant {
                    participation_id: decode_participation(participation)?,
                    profile_id: decode_profile(profile)?,
                },
                attempt,
            });
        }
    }
    let done = needs.is_empty() && !waiting;
    Ok((needs, done))
}

/// Verifier turns still needed for VALID statements without judgments.
fn verdict_needs(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
) -> Result<Vec<NewTurn>, OperationsError> {
    let mut statement = tx.prepare(VERDICT_NEEDS_SQL)?;
    let rows = statement
        .query_map(
            params![
                selection.selection_id.as_bytes(),
                selection.verifier.participation_id.into_uuid().as_bytes(),
                selection.team_id.as_bytes()
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut needs = Vec::new();
    for (statement_turn, attempt, state) in rows {
        if let Some(attempt) = next_attempt(latest(attempt, state)?) {
            needs.push(NewTurn {
                kind: TurnSubjectKind::SuccessorVerdict,
                subject_id: decode_uuid(statement_turn)?,
                actor: selection.verifier,
                attempt,
            });
        }
    }
    Ok(needs)
}

/// Whether the verification phase has nothing left to wait for: no turn
/// is waiting and no VALID statement needs another verifier attempt.
pub(super) fn verification_settled(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
) -> Result<bool, OperationsError> {
    Ok(selection.phase == SelectionPhase::Verification
        && verdict_needs(tx, selection)?.is_empty()
        && !selection.has_waiting_turns(tx)?)
}

/// Plan the turns the current phase needs; returns every PENDING turn of
/// the selection. The statements phase ends at its deadline (waiting
/// statement turns are cancelled) or once no member waits for anything.
pub(super) fn plan(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<Vec<PendingTurn>, OperationsError> {
    let Some(mut selection) = open_selection(tx, organization_id, team_id)? else {
        return Ok(Vec::new());
    };
    if !selection.still_current(tx)? || now_ms >= selection.verification_deadline_ms {
        return Ok(Vec::new());
    }
    if selection.phase == SelectionPhase::Statements {
        let (needs, done) = statement_needs(tx, &selection)?;
        if now_ms >= selection.statements_deadline_ms || done {
            cancel_waiting(
                tx,
                selection.selection_id,
                Some(TurnSubjectKind::SuccessorStatement),
                now_ms,
            )?;
            tx.execute(
                START_VERIFICATION_SQL,
                params![selection.selection_id.as_bytes(), now_ms],
            )?;
            selection.phase = SelectionPhase::Verification;
        } else {
            for turn in &needs {
                insert_turn(tx, &selection, turn, now_ms)?;
            }
        }
    }
    if selection.phase == SelectionPhase::Verification {
        for turn in &verdict_needs(tx, &selection)? {
            insert_turn(tx, &selection, turn, now_ms)?;
        }
    }
    pending(tx, &selection)
}

fn pending(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
) -> Result<Vec<PendingTurn>, OperationsError> {
    let mut statement = tx.prepare(PENDING_TURNS_SQL)?;
    let rows = statement
        .query_map(params![selection.selection_id.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, Vec<u8>>(3)?,
                row.get::<_, Vec<u8>>(4)?,
                count(row, 5, LABEL),
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(turn, kind, subject, actor, profile, attempt)| {
            Ok(PendingTurn {
                turn_id: decode_uuid(turn)?,
                organization_id: selection.organization_id,
                team_id: selection.team_id,
                selection_id: selection.selection_id,
                subject_kind: TurnSubjectKind::decode(&kind)?,
                subject_id: decode_uuid(subject)?,
                actor: MotionParticipant {
                    participation_id: decode_participation(actor)?,
                    profile_id: decode_profile(profile)?,
                },
                attempt: attempt?,
            })
        })
        .collect()
}

fn validate_dispatch(dispatch: &TurnDispatch) -> Result<(), OrganizationError> {
    let bounded = |text: &str, max: usize| {
        !text.trim().is_empty()
            && text.chars().count() <= max
            && !text.chars().any(char::is_control)
    };
    if dispatch.profile_revision == 0
        || dispatch.run_id.is_nil()
        || dispatch.prompt_digest == [0; 32]
        || !bounded(&dispatch.engine, 64)
        || !dispatch
            .model
            .as_deref()
            .is_none_or(|model| bounded(model, 128))
    {
        return Err(OrganizationError::InvalidInput("governance turn dispatch"));
    }
    Ok(())
}

/// A fresh turn token: 128 random bits as 32 lowercase hex characters,
/// never derived from any identity.
fn fresh_token() -> Result<String, OperationsError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes)
        .map_err(|error| OperationsError::Io(std::io::Error::other(error)))?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

/// The handle of a DISPATCHED turn, with the statement a verifier judges.
fn handle(connection: &Connection, turn: TurnRow) -> Result<DispatchedTurn, OperationsError> {
    let statement = match turn.subject_kind {
        TurnSubjectKind::SuccessorStatement => None,
        TurnSubjectKind::SuccessorVerdict => {
            let statement = statement_by_turn(connection, turn.subject_id)?
                .ok_or(OperationsError::Corrupt(LABEL))?;
            Some(StatementUnderReview {
                candidate: statement.candidate,
                sections: statement.sections.ok_or(OperationsError::Corrupt(LABEL))?,
            })
        }
    };
    Ok(DispatchedTurn {
        turn_id: turn.turn_id,
        organization_id: turn.organization_id,
        team_id: turn.team_id,
        selection_id: turn.selection_id,
        subject_kind: turn.subject_kind,
        subject_id: turn.subject_id,
        actor: turn.actor,
        attempt: turn.attempt,
        run_id: turn.run_id.ok_or(OperationsError::Corrupt(LABEL))?,
        token: turn.token.ok_or(OperationsError::Corrupt(LABEL))?,
        statement,
    })
}

/// A repeated claim by the same run (its first commit outcome unknown)
/// gets the same handle; another run is refused.
fn reclaim(
    connection: &Connection,
    turn: TurnRow,
    dispatch: &TurnDispatch,
) -> Result<ClaimOutcome, OrganizationError> {
    let same = StoredDispatch {
        profile_revision: Some(signed(dispatch.profile_revision)?),
        engine: Some(dispatch.engine.clone()),
        model: dispatch.model.clone(),
        prompt_digest: Some(dispatch.prompt_digest.to_vec()),
    };
    if turn.run_id != Some(dispatch.run_id) || turn.dispatch != same {
        return Err(OrganizationError::InvalidInput(
            "governance turn dispatched to another run",
        ));
    }
    Ok(ClaimOutcome::Claimed(Box::new(handle(connection, turn)?)))
}

/// Dispatch one PENDING turn whose phase is still running, with a fresh
/// token; exactly one row moves.
pub(super) fn claim(
    tx: &Transaction<'_>,
    turn_id: Uuid,
    dispatch: &TurnDispatch,
    now_ms: i64,
) -> Result<ClaimOutcome, OrganizationError> {
    validate_dispatch(dispatch)?;
    let Some(turn) = load_turn(tx, turn_id)? else {
        return Ok(ClaimOutcome::Gone);
    };
    match turn.state {
        TurnState::Pending => {}
        TurnState::Dispatched => return reclaim(tx, turn, dispatch),
        _ => return Ok(ClaimOutcome::Gone),
    }
    if live_phase(tx, &turn, now_ms)?.is_none() {
        finish(
            tx,
            turn_id,
            TurnState::Pending,
            TurnState::Cancelled,
            None,
            None,
            now_ms,
        )?;
        return Ok(ClaimOutcome::Gone);
    }
    let in_flight: i64 = tx.query_row(
        IN_FLIGHT_SQL,
        params![TurnState::Dispatched.as_str()],
        |row| row.get(0),
    )?;
    if u64::try_from(in_flight).unwrap_or(u64::MAX) >= MAX_TURNS_IN_FLIGHT {
        return Ok(ClaimOutcome::Busy);
    }
    let token = fresh_token()?;
    let changed = tx.execute(
        CLAIM_SQL,
        params![
            turn_id.as_bytes(),
            signed(dispatch.profile_revision)?,
            dispatch.engine.as_str(),
            dispatch.model.as_deref(),
            dispatch.run_id.as_bytes(),
            token.as_str(),
            dispatch.prompt_digest.to_vec(),
            now_ms,
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt(LABEL).into());
    }
    let claimed = load_turn(tx, turn_id)?.ok_or(OperationsError::Corrupt(LABEL))?;
    Ok(ClaimOutcome::Claimed(Box::new(handle(tx, claimed)?)))
}

/// A failure code: 1..=48 of `A-Z` and `_`, as the table stores it.
pub(super) fn require_failure_code(code: &str) -> Result<(), OrganizationError> {
    if code.is_empty()
        || code.len() > 48
        || !code
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte == b'_')
    {
        return Err(OrganizationError::InvalidInput(
            "governance turn failure code",
        ));
    }
    Ok(())
}

/// Skip a PENDING turn that cannot be launched; a dispatched one cannot be
/// skipped, and a finished one is left alone.
pub(super) fn skip(
    tx: &Transaction<'_>,
    turn_id: Uuid,
    code: &str,
    now_ms: i64,
) -> Result<TurnRecorded, OrganizationError> {
    require_failure_code(code)?;
    match load_turn(tx, turn_id)?.map(|turn| turn.state) {
        Some(TurnState::Pending) => {
            finish(
                tx,
                turn_id,
                TurnState::Pending,
                TurnState::Skipped,
                None,
                Some(code),
                now_ms,
            )?;
            Ok(TurnRecorded::Recorded)
        }
        Some(TurnState::Dispatched) => Err(OrganizationError::InvalidInput(
            "a dispatched governance turn cannot be skipped",
        )),
        _ => Ok(TurnRecorded::Dropped),
    }
}

/// At boot every DISPATCHED turn is LOST; returns `(turn, run)` pairs.
pub(super) fn sweep_lost(
    tx: &Transaction<'_>,
    now_ms: i64,
) -> Result<Vec<(Uuid, Uuid)>, OperationsError> {
    let mut statement = tx.prepare(DISPATCHED_SQL)?;
    let rows = statement
        .query_map(params![], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    tx.execute(LOSE_DISPATCHED_SQL, params![now_ms])?;
    rows.into_iter()
        .map(|(turn, run)| Ok((decode_uuid(turn)?, decode_uuid(run)?)))
        .collect()
}
