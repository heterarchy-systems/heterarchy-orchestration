//! The owner's recall review: the side row with its cause, whether it
//! still holds, its supersession when the leadership it is about no longer
//! leads, and the effect of the owner's KEEP or REPLACE.

use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};
use crate::{OperationsError, TeamState, WorkspaceParticipationId};

use super::super::super::mission::{decode_participation, decode_uuid};
use super::super::super::types::{OrganizationId, OrganizationTeamView};
use super::super::projection::count;
use super::super::succession::owner::{open_decision_id, supersede};
use super::super::succession::{OwnerDecisionKind, OwnerResolution};
use super::super::tally::RECALL_LEADER_SQL;
use super::signals::{self, Retention};
use super::types::{RecallReviewCause, RecallSignalCloseReason, RecallSignalView};

const LABEL: &str = "organization recall review";

const INSERT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_recall_reviews(decision_id,organization_id,signal_id,cause,leader_participation_id,leadership_revision,prior_motion_id,prior_decision_id) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
)
.as_str();
const SUBJECT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT signal_id,leader_participation_id,leadership_revision FROM ops_org_recall_reviews WHERE decision_id=?1",
)
.as_str();

/// What a review is about.
struct Subject {
    signal_id: Uuid,
    leader: WorkspaceParticipationId,
    leadership_revision: u64,
}

fn subject(connection: &Connection, decision_id: Uuid) -> Result<Subject, OperationsError> {
    let (signal, leader, revision) = connection
        .query_row(SUBJECT_SQL, params![decision_id.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                count(row, 2, LABEL),
            ))
        })
        .optional()?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    Ok(Subject {
        signal_id: decode_uuid(signal)?,
        leader: decode_participation(leader)?,
        leadership_revision: revision?,
    })
}

pub(super) fn insert(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    decision_id: Uuid,
    signal: &RecallSignalView,
    cause: RecallReviewCause,
    prior: Option<Retention>,
) -> Result<(), OperationsError> {
    let (prior_motion, prior_decision) = match prior {
        Some(Retention::Motion(id)) => (Some(id), None),
        Some(Retention::Decision(id)) => (None, Some(id)),
        None => (None, None),
    };
    tx.execute(
        INSERT_SQL,
        params![
            decision_id.as_bytes(),
            organization_id.into_uuid().as_bytes(),
            signal.signal_id.as_bytes(),
            cause.as_str(),
            signal.leader_participation_id.into_uuid().as_bytes(),
            signed(signal.leadership_revision)?,
            prior_motion.map(Uuid::into_bytes),
            prior_decision.map(Uuid::into_bytes),
        ],
    )?;
    Ok(())
}

/// Why a review no longer holds: its Team retired, or its leader no
/// longer leads at its revision.
fn stale_reason(team: &OrganizationTeamView, subject: &Subject) -> Option<RecallSignalCloseReason> {
    if team.team().state() != TeamState::Active {
        return Some(RecallSignalCloseReason::TeamRetired);
    }
    let leadership = team.leadership();
    (leadership.revision() != subject.leadership_revision
        || leadership.leader().map(|leader| leader.participation_id) != Some(subject.leader))
    .then_some(RecallSignalCloseReason::LeadershipChanged)
}

/// Whether the recall review `decision_id` still holds for the Team.
pub(in crate::organization::governance) fn holds(
    connection: &Connection,
    team: &OrganizationTeamView,
    decision_id: Uuid,
) -> Result<bool, OperationsError> {
    Ok(stale_reason(team, &subject(connection, decision_id)?).is_none())
}

/// Supersede the Team's OPEN recall review, dismissing its signal with
/// `reason`.
pub(in crate::organization::governance) fn supersede_open(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    reason: RecallSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let kind = OwnerDecisionKind::RecallReview;
    let Some(decision_id) = open_decision_id(tx, organization_id, team_id, kind)? else {
        return Ok(());
    };
    let subject = subject(tx, decision_id)?;
    supersede(tx, organization_id, team_id, &[kind], now_ms)?;
    signals::dismiss(tx, subject.signal_id, reason, now_ms)
}

/// Supersede the Team's OPEN recall review when it no longer holds.
pub(in crate::organization::governance) fn supersede_stale(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team: &OrganizationTeamView,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let team_id = team.team().team_id();
    let Some(decision_id) = open_decision_id(
        tx,
        organization_id,
        team_id,
        OwnerDecisionKind::RecallReview,
    )?
    else {
        return Ok(());
    };
    match stale_reason(team, &subject(tx, decision_id)?) {
        Some(reason) => supersede_open(tx, organization_id, team_id, reason, now_ms),
        None => Ok(()),
    }
}

/// The owner's answer, in the transaction that resolved the review: KEEP
/// closes the signal; REPLACE removes the leader as RECALLED with the
/// decision as basis, and closes the signal.
pub(in crate::organization::governance) fn apply_resolution(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    decision_id: Uuid,
    resolution: OwnerResolution,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let subject = subject(tx, decision_id)?;
    let reason = match resolution {
        OwnerResolution::Keep => RecallSignalCloseReason::Kept,
        OwnerResolution::Replace => {
            let changed = tx.execute(
                RECALL_LEADER_SQL,
                params![
                    organization_id.into_uuid().as_bytes(),
                    team_id.as_bytes(),
                    decision_id.as_bytes(),
                    now_ms,
                    subject.leader.into_uuid().as_bytes(),
                    signed(subject.leadership_revision)?,
                ],
            )?;
            if changed != 1 {
                return Err(OperationsError::Corrupt(LABEL));
            }
            RecallSignalCloseReason::Replaced
        }
        _ => return Err(OperationsError::Corrupt(LABEL)),
    };
    signals::close_escalated(tx, subject.signal_id, reason, now_ms)
}
