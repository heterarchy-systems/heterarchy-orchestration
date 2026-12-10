//! Read models of the agent-performed recall, each from one read in the
//! caller's transaction.

use uuid::Uuid;

use crate::OperationsError;
use crate::pg_db::{Connection, OptionalExtension, Row, params};

use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::OrganizationId;
use super::super::projection::count;
use super::super::types::MotionParticipant;
use super::types::{
    RecallActKind, RecallBallotActView, RecallExclusionReason, RecallExclusionView,
    RecallInvalidCode, RecallOpinionView, RecallOrigin, RecallPhase, RecallProceedingsView,
    RecallReviewCause, RecallReviewView, RecallSignalCloseReason, RecallSignalKind,
    RecallSignalState, RecallSignalView, RecallVoidCause,
};

const SIGNAL_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.signal_id,s.kind,s.grounds_key,s.leader_participation_id,s.leadership_revision,s.facts_json,s.detected_at_ms,s.state,s.motion_id,s.decision_id,s.close_reason,s.retry_after_ms,s.closed_at_ms FROM ops_org_recall_signals AS s WHERE s.signal_id=?1",
)
.as_str();
const PENDING_SIGNALS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.signal_id,s.kind,s.grounds_key,s.leader_participation_id,s.leadership_revision,s.facts_json,s.detected_at_ms,s.state,s.motion_id,s.decision_id,s.close_reason,s.retry_after_ms,s.closed_at_ms FROM ops_org_recall_signals AS s WHERE s.organization_id=?1 AND s.team_id=?2 AND s.state='PENDING' ORDER BY s.detected_at_ms,s.signal_id",
)
.as_str();
const PROCEEDINGS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT origin,signal_id,owner_grounds,phase,opinions_deadline_ms,ballots_deadline_ms,ballots_started_at_ms,void_cause FROM ops_org_proceedings WHERE subject_id=?1 AND scope='TEAM_RECALL'",
)
.as_str();
const OPINIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT o.participation_id,p.agent_profile_id,o.turn_id,o.opinion,o.recorded_at_ms FROM ops_org_proceeding_opinions AS o JOIN ops_workspace_participations AS p ON p.workspace_id=o.organization_id AND p.participation_id=o.participation_id WHERE o.subject_id=?1 ORDER BY o.recorded_at_ms,o.participation_id",
)
.as_str();
const BALLOT_ACTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT a.participation_id,p.agent_profile_id,a.turn_id,a.kind,a.reason,a.invalid_code,a.recorded_at_ms FROM ops_org_proceeding_ballot_acts AS a JOIN ops_workspace_participations AS p ON p.workspace_id=a.organization_id AND p.participation_id=a.participation_id WHERE a.subject_id=?1 ORDER BY a.recorded_at_ms,a.participation_id",
)
.as_str();
const EXCLUSIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT x.participation_id,p.agent_profile_id,x.reason FROM ops_org_proceeding_exclusions AS x JOIN ops_workspace_participations AS p ON p.workspace_id=x.organization_id AND p.participation_id=x.participation_id WHERE x.subject_id=?1 ORDER BY x.participation_id",
)
.as_str();
const REVIEW_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT cause,leader_participation_id,leadership_revision,signal_id,prior_motion_id,prior_decision_id FROM ops_org_recall_reviews WHERE decision_id=?1",
)
.as_str();

pub(in crate::organization::governance) fn participant(
    row: &Row<'_>,
    at: usize,
) -> Result<MotionParticipant, OperationsError> {
    Ok(MotionParticipant {
        participation_id: decode_participation(row.get(at)?)?,
        profile_id: decode_profile(row.get(at + 1)?)?,
    })
}

pub(in crate::organization::governance) fn optional_uuid(
    raw: Option<Vec<u8>>,
) -> Result<Option<Uuid>, OperationsError> {
    raw.map(decode_uuid).transpose()
}

fn decode_signal(row: &Row<'_>) -> Result<RecallSignalView, OperationsError> {
    let label = "organization recall signal";
    Ok(RecallSignalView {
        signal_id: decode_uuid(row.get(0)?)?,
        kind: RecallSignalKind::decode(&row.get::<_, String>(1)?)?,
        grounds_key: decode_uuid(row.get(2)?)?,
        leader_participation_id: decode_participation(row.get(3)?)?,
        leadership_revision: count(row, 4, label)?,
        facts_json: row.get(5)?,
        detected_at_ms: row.get(6)?,
        state: RecallSignalState::decode(&row.get::<_, String>(7)?)?,
        motion_id: optional_uuid(row.get(8)?)?,
        decision_id: optional_uuid(row.get(9)?)?,
        close_reason: row
            .get::<_, Option<String>>(10)?
            .as_deref()
            .map(RecallSignalCloseReason::decode)
            .transpose()?,
        retry_after_ms: row.get(11)?,
        closed_at_ms: row.get(12)?,
    })
}

pub(in crate::organization::governance) fn list<T>(
    connection: &Connection,
    sql: &str,
    params: &[&dyn crate::pg_db::ToPgParam],
    decode: fn(&Row<'_>) -> Result<T, OperationsError>,
) -> Result<Vec<T>, OperationsError> {
    let mut statement = connection.prepare(sql)?;
    statement
        .query_map(params, |row| Ok(decode(row)))?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .collect()
}

pub(in crate::organization::governance) fn signal(
    connection: &Connection,
    signal_id: Uuid,
) -> Result<Option<RecallSignalView>, OperationsError> {
    connection
        .query_row(SIGNAL_SQL, params![signal_id.as_bytes()], |row| {
            Ok(decode_signal(row))
        })
        .optional()?
        .transpose()
}

/// The Team's PENDING signals, oldest first.
pub(in crate::organization::governance) fn pending_signals(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Vec<RecallSignalView>, OperationsError> {
    list(
        connection,
        PENDING_SIGNALS_SQL,
        params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
        decode_signal,
    )
}

/// The proceedings of an agent-driven recall; `None` for a legacy motion.
pub(in crate::organization::governance) fn proceedings(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<Option<RecallProceedingsView>, OperationsError> {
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
        .optional()?;
    let Some((origin, signal_id, owner_grounds, phase, opinions, ballots, started, void)) = row
    else {
        return Ok(None);
    };
    let signal = match optional_uuid(signal_id)? {
        Some(signal_id) => Some(
            signal(connection, signal_id)?
                .ok_or(OperationsError::Corrupt("organization recall signal"))?,
        ),
        None => None,
    };
    Ok(Some(RecallProceedingsView {
        origin: RecallOrigin::decode(&origin)?,
        signal,
        owner_grounds,
        phase: RecallPhase::decode(&phase)?,
        opinions_deadline_ms: opinions,
        ballots_deadline_ms: ballots,
        ballots_started_at_ms: started,
        void_cause: void.as_deref().map(RecallVoidCause::decode).transpose()?,
    }))
}

pub(in crate::organization::governance) fn opinions(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<Vec<RecallOpinionView>, OperationsError> {
    list(
        connection,
        OPINIONS_SQL,
        params![motion_id.as_bytes()],
        |row| {
            Ok(RecallOpinionView {
                author: participant(row, 0)?,
                turn_id: decode_uuid(row.get(2)?)?,
                opinion: row.get(3)?,
                recorded_at_ms: row.get(4)?,
            })
        },
    )
}

pub(in crate::organization::governance) fn ballot_acts(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<Vec<RecallBallotActView>, OperationsError> {
    list(
        connection,
        BALLOT_ACTS_SQL,
        params![motion_id.as_bytes()],
        |row| {
            Ok(RecallBallotActView {
                voter: participant(row, 0)?,
                turn_id: optional_uuid(row.get(2)?)?,
                kind: RecallActKind::decode(&row.get::<_, String>(3)?)?,
                reason: row.get(4)?,
                invalid_code: row
                    .get::<_, Option<String>>(5)?
                    .as_deref()
                    .map(RecallInvalidCode::decode)
                    .transpose()?,
                recorded_at_ms: row.get(6)?,
            })
        },
    )
}

pub(in crate::organization::governance) fn exclusions(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<Vec<RecallExclusionView>, OperationsError> {
    list(
        connection,
        EXCLUSIONS_SQL,
        params![motion_id.as_bytes()],
        |row| {
            Ok(RecallExclusionView {
                member: participant(row, 0)?,
                reason: RecallExclusionReason::decode(&row.get::<_, String>(2)?)?,
            })
        },
    )
}

/// The cause and facts of a recall review decision.
pub(in crate::organization::governance) fn review(
    connection: &Connection,
    decision_id: Uuid,
) -> Result<Option<RecallReviewView>, OperationsError> {
    let label = "organization recall review";
    let row = connection
        .query_row(REVIEW_SQL, params![decision_id.as_bytes()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                count(row, 2, label),
                row.get::<_, Vec<u8>>(3)?,
                row.get::<_, Option<Vec<u8>>>(4)?,
                row.get::<_, Option<Vec<u8>>>(5)?,
            ))
        })
        .optional()?;
    let Some((cause, leader, revision, signal_id, prior_motion, prior_decision)) = row else {
        return Ok(None);
    };
    Ok(Some(RecallReviewView {
        decision_id,
        cause: RecallReviewCause::decode(&cause)?,
        leader_participation_id: decode_participation(leader)?,
        leadership_revision: revision?,
        signal: signal(connection, decode_uuid(signal_id)?)?
            .ok_or(OperationsError::Corrupt(label))?,
        prior_motion_id: optional_uuid(prior_motion)?,
        prior_decision_id: optional_uuid(prior_decision)?,
    }))
}
