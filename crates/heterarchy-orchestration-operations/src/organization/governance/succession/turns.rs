//! Governance turns: planning the turns a phase needs, claiming one for a
//! runner call with a fresh token, skipping one that cannot run, releasing
//! one whose run never started, and the LOST sweeps (boot, and overdue
//! turns), all in short transactions; the runner call itself happens
//! between them, and `acts` records its result. A turn belongs to a
//! successor selection, a recall motion, or the Orchestrator's vote or
//! selection round (`TurnScope`); everything but the phase check and the
//! planning is shared by all of them.

use heterarchy_orchestration_policy::organization_governance::succession::{
    MAX_TURN_ATTEMPTS, MAX_TURNS_IN_FLIGHT, TURN_LOST_GRACE_MS, TURN_RELEASE_BACKOFF_MS,
};
use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};

use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::orchestrator::projection::statement_by_turn as round_statement_by_turn;
use super::super::orchestrator::selection::round_phase_live;
use super::super::projection::count;
use super::super::recall::recall_phase_live;
use super::super::types::MotionParticipant;
use super::projection::statement_by_turn;
use super::selection::{OpenSelection, open_selection};
use super::types::{
    ClaimOutcome, DispatchedTurn, PendingTurn, SelectionPhase, StatementUnderReview, SuccessorPlan,
    TurnDispatch, TurnRecorded, TurnScope, TurnState, TurnSubjectKind,
};

const TURN_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT g.organization_id,g.team_id,g.selection_id,g.subject_kind,g.subject_id,g.actor_participation_id,g.actor_profile_id,g.attempt,g.state,g.token,g.run_id,g.profile_revision,g.engine,g.model,g.prompt_digest,g.last_released_at_ms,g.motion_id,(SELECT st.selection_id FROM ops_org_orchestrator_statements AS st WHERE g.subject_kind='ORCHESTRATOR_VERDICT' AND st.turn_id=g.subject_id) FROM ops_org_governance_turns AS g WHERE g.turn_id=?1",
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
const DISPATCHED_KIND_RUNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT run_id FROM ops_org_governance_turns WHERE (selection_id=?1 OR motion_id=?1 OR (selection_id IS NULL AND motion_id IS NULL AND (subject_id=?1 OR (subject_kind='ORCHESTRATOR_VERDICT' AND subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=?1))))) AND subject_kind=?2 AND state='DISPATCHED' ORDER BY turn_id",
)
.as_str();
const DISPATCHED_RUNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT run_id FROM ops_org_governance_turns WHERE (selection_id=?1 OR motion_id=?1 OR (selection_id IS NULL AND motion_id IS NULL AND (subject_id=?1 OR (subject_kind='ORCHESTRATOR_VERDICT' AND subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=?1))))) AND state='DISPATCHED' ORDER BY turn_id",
)
.as_str();
const RELEASE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='PENDING',profile_revision=NULL,engine=NULL,model=NULL,run_id=NULL,token=NULL,prompt_digest=NULL,dispatched_at_ms=NULL,release_count=release_count+1,last_release_code=?2,last_released_at_ms=MAX(dispatched_at_ms,?3) WHERE turn_id=?1 AND state='DISPATCHED'",
)
.as_str();
/// DISPATCHED turns past their kind's timeout and the grace: `?1` is the
/// cutoff of opinion turns, `?2` of ballot turns, `?3` of statement and
/// verifier turns; every kind is listed, so an unknown one is never
/// overdue.
const OVERDUE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,run_id FROM ops_org_governance_turns WHERE state='DISPATCHED' AND dispatched_at_ms<=CASE WHEN subject_kind IN('RECALL_OPINION','ORCHESTRATOR_OPINION') THEN ?1 WHEN subject_kind IN('RECALL_BALLOT','ORCHESTRATOR_BALLOT') THEN ?2 WHEN subject_kind IN('SUCCESSOR_STATEMENT','SUCCESSOR_VERDICT','ORCHESTRATOR_STATEMENT','ORCHESTRATOR_VERDICT') THEN ?3 END ORDER BY turn_id",
)
.as_str();
const LOSE_OVERDUE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='LOST',finished_at_ms=MAX(created_at_ms,?4) WHERE state='DISPATCHED' AND dispatched_at_ms<=CASE WHEN subject_kind IN('RECALL_OPINION','ORCHESTRATOR_OPINION') THEN ?1 WHEN subject_kind IN('RECALL_BALLOT','ORCHESTRATOR_BALLOT') THEN ?2 WHEN subject_kind IN('SUCCESSOR_STATEMENT','SUCCESSOR_VERDICT','ORCHESTRATOR_STATEMENT','ORCHESTRATOR_VERDICT') THEN ?3 END",
)
.as_str();
const CANCEL_WAITING_KIND_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='CANCELLED',finished_at_ms=MAX(created_at_ms,?3) WHERE (selection_id=?1 OR motion_id=?1 OR (selection_id IS NULL AND motion_id IS NULL AND (subject_id=?1 OR (subject_kind='ORCHESTRATOR_VERDICT' AND subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=?1))))) AND subject_kind=?2 AND state IN('PENDING','DISPATCHED')",
)
.as_str();
const CANCEL_WAITING_ALL_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_governance_turns SET state='CANCELLED',finished_at_ms=MAX(created_at_ms,?2) WHERE (selection_id=?1 OR motion_id=?1 OR (selection_id IS NULL AND motion_id IS NULL AND (subject_id=?1 OR (subject_kind='ORCHESTRATOR_VERDICT' AND subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements AS st WHERE st.selection_id=?1))))) AND state IN('PENDING','DISPATCHED')",
)
.as_str();
const DISPATCHED_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,run_id FROM ops_org_governance_turns WHERE state='DISPATCHED' ORDER BY turn_id",
)
.as_str();
/// Record the boot sweep of every DISPATCHED turn before it is LOST: a
/// restart is not the actor's non-answer.
const RECORD_SWEEP_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_governance_turn_sweeps(turn_id,organization_id,swept_at_ms) SELECT turn_id,organization_id,MAX(dispatched_at_ms,?1) FROM ops_org_governance_turns WHERE state='DISPATCHED'",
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
    "INSERT INTO ops_org_governance_turns(turn_id,organization_id,team_id,selection_id,motion_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt,state,created_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,'PENDING',?11)",
)
.as_str();
const PENDING_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT turn_id,subject_kind,subject_id,actor_participation_id,actor_profile_id,attempt FROM ops_org_governance_turns WHERE selection_id=?1 AND state='PENDING' AND (last_released_at_ms IS NULL OR last_released_at_ms<=?2) ORDER BY created_at_ms,turn_id",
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

/// One stored governance turn's identity, state and dispatch.
pub(in crate::organization::governance) struct TurnRow {
    pub(in crate::organization::governance) turn_id: Uuid,
    pub(in crate::organization::governance) organization_id: OrganizationId,
    pub(in crate::organization::governance) team_id: Uuid,
    pub(in crate::organization::governance) scope: TurnScope,
    pub(in crate::organization::governance) subject_kind: TurnSubjectKind,
    pub(in crate::organization::governance) subject_id: Uuid,
    pub(in crate::organization::governance) actor: MotionParticipant,
    pub(in crate::organization::governance) attempt: u64,
    pub(in crate::organization::governance) state: TurnState,
    pub(in crate::organization::governance) token: Option<String>,
    pub(in crate::organization::governance) run_id: Option<Uuid>,
    dispatch: StoredDispatch,
    last_released_at_ms: Option<i64>,
}

fn decode_turn_row(turn_id: Uuid, row: &crate::pg_db::Row<'_>) -> Result<TurnRow, OperationsError> {
    let organization = decode_uuid(row.get(0)?)?;
    let selection: Option<Vec<u8>> = row.get(2)?;
    let motion: Option<Vec<u8>> = row.get(16)?;
    let round: Option<Vec<u8>> = row.get(17)?;
    let run: Option<Vec<u8>> = row.get(10)?;
    let subject_kind = TurnSubjectKind::decode(&row.get::<_, String>(3)?)?;
    let subject_id = decode_uuid(row.get(4)?)?;
    let scope = match (subject_kind, selection, motion) {
        (
            TurnSubjectKind::SuccessorStatement | TurnSubjectKind::SuccessorVerdict,
            Some(selection),
            None,
        ) => TurnScope::Selection(decode_uuid(selection)?),
        (TurnSubjectKind::RecallOpinion | TurnSubjectKind::RecallBallot, None, Some(motion)) => {
            TurnScope::Motion(decode_uuid(motion)?)
        }
        (
            TurnSubjectKind::OrchestratorOpinion | TurnSubjectKind::OrchestratorBallot,
            None,
            None,
        ) => TurnScope::OrchestratorMotion(subject_id),
        (TurnSubjectKind::OrchestratorStatement, None, None) => {
            TurnScope::OrchestratorSelection(subject_id)
        }
        (TurnSubjectKind::OrchestratorVerdict, None, None) => TurnScope::OrchestratorSelection(
            decode_uuid(round.ok_or(OperationsError::Corrupt(LABEL))?)?,
        ),
        _ => return Err(OperationsError::Corrupt(LABEL)),
    };
    Ok(TurnRow {
        turn_id,
        organization_id: OrganizationId::from_uuid(organization)
            .map_err(|_| OperationsError::Corrupt(LABEL))?,
        team_id: decode_uuid(row.get(1)?)?,
        scope,
        subject_kind,
        subject_id,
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
        last_released_at_ms: row.get(15)?,
    })
}

pub(in crate::organization::governance) fn load_turn(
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

/// Whether the turn's phase, of its selection or its recall, is still
/// running at `now_ms`.
pub(in crate::organization::governance) fn live_phase(
    connection: &Connection,
    turn: &TurnRow,
    now_ms: i64,
) -> Result<bool, OperationsError> {
    let selection_id = match turn.scope {
        TurnScope::Motion(motion_id) | TurnScope::OrchestratorMotion(motion_id) => {
            return recall_phase_live(connection, motion_id, turn.subject_kind, now_ms);
        }
        TurnScope::OrchestratorSelection(round_id) => {
            return round_phase_live(connection, round_id, turn.subject_kind, now_ms);
        }
        TurnScope::Selection(selection_id) => selection_id,
    };
    let Some(selection) = open_selection(connection, turn.organization_id, turn.team_id)? else {
        return Ok(false);
    };
    let (phase, deadline) = match turn.subject_kind {
        TurnSubjectKind::SuccessorStatement => {
            (SelectionPhase::Statements, selection.statements_deadline_ms)
        }
        TurnSubjectKind::SuccessorVerdict => (
            SelectionPhase::Verification,
            selection.verification_deadline_ms,
        ),
        _ => return Err(OperationsError::Corrupt(LABEL)),
    };
    Ok(selection.selection_id == selection_id && selection.phase == phase && now_ms < deadline)
}

pub(in crate::organization::governance) fn finish(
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

/// Cancel the waiting turns of a selection or a recall, of one kind or of
/// every kind; returns the runs of the DISPATCHED ones, for a best-effort
/// cancel.
pub(in crate::organization::governance) fn cancel_waiting(
    tx: &Transaction<'_>,
    scope: TurnScope,
    kind: Option<TurnSubjectKind>,
    now_ms: i64,
) -> Result<Vec<Uuid>, OperationsError> {
    let selection_id = scope.id();
    let runs = if let Some(kind) = kind {
        let mut statement = tx.prepare(DISPATCHED_KIND_RUNS_SQL)?;
        statement
            .query_map(params![selection_id.as_bytes(), kind.as_str()], |row| {
                row.get::<_, Vec<u8>>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let mut statement = tx.prepare(DISPATCHED_RUNS_SQL)?;
        statement
            .query_map(params![selection_id.as_bytes()], |row| {
                row.get::<_, Vec<u8>>(0)
            })?
            .collect::<Result<Vec<_>, _>>()?
    };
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
    runs.into_iter().map(decode_uuid).collect()
}

/// The next attempt a subject needs, from its latest attempt and state: a
/// FAILED or LOST attempt is retried once, a MALFORMED ballot too.
pub(in crate::organization::governance) fn next_attempt(
    kind: TurnSubjectKind,
    latest: Option<(u64, TurnState)>,
) -> Option<u64> {
    match latest {
        None => Some(1),
        Some((attempt, TurnState::Failed | TurnState::Lost)) if attempt < MAX_TURN_ATTEMPTS => {
            Some(attempt + 1)
        }
        Some((attempt, TurnState::Malformed))
            if matches!(
                kind,
                TurnSubjectKind::RecallBallot | TurnSubjectKind::OrchestratorBallot
            ) && attempt < MAX_TURN_ATTEMPTS =>
        {
            Some(attempt + 1)
        }
        Some(_) => None,
    }
}

pub(in crate::organization::governance) fn latest(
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
pub(in crate::organization::governance) struct NewTurn {
    pub(in crate::organization::governance) kind: TurnSubjectKind,
    pub(in crate::organization::governance) subject_id: Uuid,
    pub(in crate::organization::governance) actor: MotionParticipant,
    pub(in crate::organization::governance) attempt: u64,
}

/// Insert a PENDING turn of a selection or a recall; its identity is
/// `UUIDv5(scope, kind, subject, actor, attempt)`.
pub(in crate::organization::governance) fn insert_turn(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    scope: TurnScope,
    turn: &NewTurn,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let (selection_id, motion_id) = match scope {
        TurnScope::Selection(id) => (Some(id), None),
        TurnScope::Motion(id) => (None, Some(id)),
        TurnScope::OrchestratorMotion(_) | TurnScope::OrchestratorSelection(_) => (None, None),
    };
    let turn_id = Uuid::new_v5(
        &scope.id(),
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
            organization_id.into_uuid().as_bytes(),
            team_id.as_bytes(),
            selection_id.map(Uuid::into_bytes),
            motion_id.map(Uuid::into_bytes),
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
        if let Some(attempt) = next_attempt(TurnSubjectKind::SuccessorStatement, latest) {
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
        if let Some(attempt) =
            next_attempt(TurnSubjectKind::SuccessorVerdict, latest(attempt, state)?)
        {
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
/// the selection not released within the backoff. The statements phase
/// ends at its deadline (waiting statement turns are cancelled) or once no
/// member waits for anything.
pub(super) fn plan(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<SuccessorPlan, OperationsError> {
    let Some(mut selection) = open_selection(tx, organization_id, team_id)? else {
        return Ok(SuccessorPlan::default());
    };
    if !selection.still_current(tx)? || now_ms >= selection.verification_deadline_ms {
        return Ok(SuccessorPlan::default());
    }
    let mut cancelled_runs = Vec::new();
    if selection.phase == SelectionPhase::Statements {
        let (needs, done) = statement_needs(tx, &selection)?;
        if now_ms >= selection.statements_deadline_ms || done {
            cancelled_runs = cancel_waiting(
                tx,
                TurnScope::Selection(selection.selection_id),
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
                insert_selection_turn(tx, &selection, turn, now_ms)?;
            }
        }
    }
    if selection.phase == SelectionPhase::Verification {
        for turn in &verdict_needs(tx, &selection)? {
            insert_selection_turn(tx, &selection, turn, now_ms)?;
        }
    }
    Ok(SuccessorPlan {
        pending: pending(tx, &selection, now_ms)?,
        cancelled_runs,
    })
}

fn insert_selection_turn(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
    turn: &NewTurn,
    now_ms: i64,
) -> Result<(), OperationsError> {
    insert_turn(
        tx,
        selection.organization_id,
        selection.team_id,
        TurnScope::Selection(selection.selection_id),
        turn,
        now_ms,
    )
}

/// The latest release time a turn may carry and still be claimed at
/// `now_ms`.
pub(in crate::organization::governance) fn release_settled_at(
    now_ms: i64,
) -> Result<i64, OperationsError> {
    Ok(now_ms.saturating_sub(signed(TURN_RELEASE_BACKOFF_MS)?))
}

fn pending(
    tx: &Transaction<'_>,
    selection: &OpenSelection,
    now_ms: i64,
) -> Result<Vec<PendingTurn>, OperationsError> {
    let settled = release_settled_at(now_ms)?;
    let mut statement = tx.prepare(PENDING_TURNS_SQL)?;
    let rows = statement
        .query_map(params![selection.selection_id.as_bytes(), settled], |row| {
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
                scope: TurnScope::Selection(selection.selection_id),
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
        TurnSubjectKind::SuccessorStatement
        | TurnSubjectKind::RecallOpinion
        | TurnSubjectKind::RecallBallot
        | TurnSubjectKind::OrchestratorOpinion
        | TurnSubjectKind::OrchestratorBallot
        | TurnSubjectKind::OrchestratorStatement => None,
        TurnSubjectKind::SuccessorVerdict | TurnSubjectKind::OrchestratorVerdict => {
            let statement = if turn.subject_kind == TurnSubjectKind::SuccessorVerdict {
                statement_by_turn(connection, turn.subject_id)?
            } else {
                round_statement_by_turn(connection, turn.subject_id)?
            }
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
        scope: turn.scope,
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
    if !live_phase(tx, &turn, now_ms)? {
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
    let settled = release_settled_at(now_ms)?;
    if turn
        .last_released_at_ms
        .is_some_and(|released| released > settled)
    {
        return Ok(ClaimOutcome::Deferred);
    }
    if in_flight(tx)? >= MAX_TURNS_IN_FLIGHT {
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
pub(in crate::organization::governance) fn require_failure_code(
    code: &str,
) -> Result<(), OrganizationError> {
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

/// Governance turns DISPATCHED now, system-wide.
pub(super) fn in_flight(connection: &Connection) -> Result<u64, OperationsError> {
    let in_flight: i64 = connection.query_row(
        IN_FLIGHT_SQL,
        params![TurnState::Dispatched.as_str()],
        |row| row.get(0),
    )?;
    u64::try_from(in_flight).map_err(|_| OperationsError::Corrupt(LABEL))
}

/// Put a DISPATCHED turn whose run never started back to PENDING: same
/// attempt, dispatch and token cleared, release counted with its code.
pub(super) fn release_row(
    tx: &Transaction<'_>,
    turn_id: Uuid,
    code: &str,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let changed = tx.execute(RELEASE_SQL, params![turn_id.as_bytes(), code, now_ms])?;
    if changed != 1 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

/// Every DISPATCHED turn past its kind's runner timeout and the grace is
/// LOST; returns `(turn, run)` pairs. A late result then finds no
/// DISPATCHED turn and is dropped.
pub(super) fn expire_overdue(
    tx: &Transaction<'_>,
    now_ms: i64,
) -> Result<Vec<(Uuid, Uuid)>, OperationsError> {
    let cutoff = |kind: TurnSubjectKind| -> Result<i64, OperationsError> {
        Ok(now_ms.saturating_sub(signed(kind.timeout_ms())? + signed(TURN_LOST_GRACE_MS)?))
    };
    let opinion = cutoff(TurnSubjectKind::RecallOpinion)?;
    let ballot = cutoff(TurnSubjectKind::RecallBallot)?;
    let successor = cutoff(TurnSubjectKind::SuccessorStatement)?;
    let mut statement = tx.prepare(OVERDUE_SQL)?;
    let rows = statement
        .query_map(params![opinion, ballot, successor], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    tx.execute(
        LOSE_OVERDUE_SQL,
        params![opinion, ballot, successor, now_ms],
    )?;
    rows.into_iter()
        .map(|(turn, run)| Ok((decode_uuid(turn)?, decode_uuid(run)?)))
        .collect()
}

/// At boot every DISPATCHED turn is LOST, with its sweep recorded so the
/// loss never counts against its actor; returns `(turn, run)` pairs.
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
    tx.execute(RECORD_SWEEP_SQL, params![now_ms])?;
    tx.execute(LOSE_DISPATCHED_SQL, params![now_ms])?;
    rows.into_iter()
        .map(|(turn, run)| Ok((decode_uuid(turn)?, decode_uuid(run)?)))
        .collect()
}
