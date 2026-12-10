//! Orchestrator signals: the epoch-bounded scan (run inside the recall
//! scan, before the shared marks advance) for a poor result of a Team the
//! Orchestrator managed directly and for the loss of its verifier
//! standing, and the Organization-level signal step that dismisses,
//! covers, or opens the vote or the owner review for the oldest PENDING
//! signal due.

use heterarchy_orchestration_policy::organization_governance::orchestrator::{
    OrchestratorGround, OrchestratorOpening, OrchestratorReviewCause, orchestrator_opening,
};
use heterarchy_orchestration_policy::organization_governance::recall::{
    MissionResultFacts, not_run_retry_after_ms, poor_mission_result,
};
use heterarchy_orchestration_policy::organization_governance::succession::VERIFIER_MISTAKES_BEFORE_REPLACEMENT;
use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};

use super::super::super::invariant;
use super::super::super::mission::{decode_participation, decode_uuid};
use super::super::super::time;
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::projection::count;
use super::super::recall::signals::obligations;
use super::decisions::{self, NewDecision, Prior};
use super::seat::{self, Seat};
use super::types::{
    OrchestratorDecisionCause, OrchestratorDecisionKind, OrchestratorOpened,
    OrchestratorSignalCloseReason, OrchestratorSignalKind, OrchestratorSubjectKind, StoredMistake,
    StoredPoorDirectResult, StoredStandingLost,
};
use super::vote::{self, Ground};

const LABEL: &str = "organization orchestrator signal";

/// DECIDED dispositions of an ACTIVE Team of an ACTIVE Organization's
/// started plans from the scan mark on, with no Orchestrator signal of
/// their Mission yet, with the Team's leadership now.
const DIRECT_CANDIDATES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.disposition_id,d.organization_id,d.team_id,d.mission_id,d.plan_id,d.plan_revision,d.leadership_revision_before,d.leadership_revision_after,d.recorded_at_ms,l.state,l.revision,l.updated_at_ms,pl.started_at_ms FROM ops_org_mission_dispositions AS d JOIN ops_org_recall_signal_epochs AS e ON e.organization_id=d.organization_id JOIN ops_org_registry AS r ON r.organization_id=d.organization_id JOIN ops_org_workspace_links AS wl ON wl.organization_id=r.organization_id JOIN ops_org_team_leadership AS l ON l.organization_id=d.organization_id AND l.team_id=d.team_id JOIN ops_teams AS ot ON ot.workspace_id=d.organization_id AND ot.team_id=d.team_id JOIN ops_org_mission_plans AS pl ON pl.plan_id=d.plan_id WHERE d.kind='DECIDED' AND d.recorded_at_ms>=e.scanned_through_ms AND r.state='ACTIVE' AND ot.state='ACTIVE' AND pl.started_at_ms IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_signals AS s WHERE s.organization_id=d.organization_id AND s.kind='POOR_DIRECT_RESULT' AND s.grounds_key=d.mission_id) ORDER BY d.recorded_at_ms,d.disposition_id",
)
.as_str();
const SCANNED_ORGANIZATIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.organization_id,e.enabled_at_ms FROM ops_org_registry AS r JOIN ops_org_workspace_links AS wl ON wl.organization_id=r.organization_id JOIN ops_org_recall_signal_epochs AS e ON e.organization_id=r.organization_id WHERE r.state='ACTIVE' ORDER BY r.organization_id",
)
.as_str();
const SIGNAL_EXISTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_orchestrator_signals WHERE signal_id=?1 OR (organization_id=?2 AND kind=?3 AND grounds_key=?4)",
)
.as_str();
const INSERT_SIGNAL_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_signals(signal_id,organization_id,kind,grounds_key,seat_revision,orchestrator_participation_id,facts_json,detected_at_ms,state) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'PENDING')",
)
.as_str();
const PENDING_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT signal_id,seat_revision,orchestrator_participation_id,detected_at_ms,retry_after_ms FROM ops_org_orchestrator_signals WHERE organization_id=?1 AND state='PENDING' ORDER BY detected_at_ms,signal_id",
)
.as_str();
const CLOSE_PENDING_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_signals SET state=?2,close_reason=?3,closed_at_ms=MAX(detected_at_ms,?4),retry_after_ms=NULL WHERE signal_id=?1 AND state='PENDING'",
)
.as_str();
const CLOSE_KEEPING_STATE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_signals SET close_reason=?2,closed_at_ms=MAX(detected_at_ms,?3) WHERE signal_id=?1 AND state=?4 AND closed_at_ms IS NULL",
)
.as_str();
const MARK_OPENED_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_signals SET state='OPENED',motion_id=?2,retry_after_ms=NULL WHERE signal_id=?1 AND state='PENDING'",
)
.as_str();
const MARK_ESCALATED_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_signals SET state='ESCALATED',decision_id=?2,retry_after_ms=NULL WHERE signal_id=?1 AND state='PENDING'",
)
.as_str();
const REOPEN_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_signals SET state='PENDING',retry_after_ms=?2 WHERE signal_id=?1 AND state='OPENED'",
)
.as_str();
/// The Organization's other PENDING signals wait at least as long as the
/// one whose vote could not run.
const DEFER_PENDING_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_signals SET retry_after_ms=?3 WHERE organization_id=?2 AND state='PENDING' AND signal_id!=?1 AND (retry_after_ms IS NULL OR retry_after_ms<?3)",
)
.as_str();
const NOT_RUN_COUNT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_proceedings WHERE scope='ORCHESTRATOR' AND signal_id=?1 AND void_cause='NOT_RUN'",
)
.as_str();
/// A vote on the seat that was OPEN when the signal was detected and ran.
const RAN_VOTE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_orchestrator_motions WHERE organization_id=?1 AND seat_revision=?2 AND state='CLOSED' AND outcome IN('REPLACE','RETAINED') AND opened_at_ms<=?3 AND closed_at_ms>?3 LIMIT 1",
)
.as_str();
const ANY_OPEN_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT CASE WHEN EXISTS(SELECT 1 FROM ops_org_orchestrator_motions WHERE organization_id=?1 AND state='OPEN') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_selections WHERE organization_id=?1 AND state='OPEN') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions WHERE organization_id=?1 AND state='OPEN') THEN 1 ELSE 0 END",
)
.as_str();

/// Whether an Organization-level vote, round or decision is OPEN.
pub(super) fn anything_open(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<bool, OperationsError> {
    let open: i64 = connection.query_row(
        ANY_OPEN_SQL,
        params![organization_id.into_uuid().as_bytes()],
        |row| row.get(0),
    )?;
    Ok(open == 1)
}

/// Record every new Orchestrator signal; returns how many it recorded.
pub(in crate::organization::governance) fn scan(
    tx: &Transaction<'_>,
    now_ms: i64,
) -> Result<u64, OperationsError> {
    Ok(scan_direct(tx)? + scan_standing(tx, now_ms)?)
}

fn insert(
    tx: &Transaction<'_>,
    seat: &Seat,
    signal_id: Uuid,
    kind: OrchestratorSignalKind,
    grounds_key: Uuid,
    facts_json: &str,
    detected_at_ms: i64,
) -> Result<bool, OperationsError> {
    let organization = seat.organization_id.into_uuid();
    let exists = tx
        .query_row(
            SIGNAL_EXISTS_SQL,
            params![
                signal_id.as_bytes(),
                organization.as_bytes(),
                kind.as_str(),
                grounds_key.as_bytes()
            ],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if exists {
        return Ok(false);
    }
    tx.execute(
        INSERT_SIGNAL_SQL,
        params![
            signal_id.as_bytes(),
            organization.as_bytes(),
            kind.as_str(),
            grounds_key.as_bytes(),
            signed(seat.revision)?,
            seat.actor.participation_id.into_uuid().as_bytes(),
            facts_json,
            detected_at_ms,
        ],
    )?;
    Ok(true)
}

/// `POOR_DIRECT_RESULT`: a decided Mission of a Team LEADERLESS since before
/// its plan started and still at the disposition's leadership revision,
/// that seated no leader, under an Orchestrator seated by the plan's
/// start, with a poor result by the team signal's own predicate.
fn scan_direct(tx: &Transaction<'_>) -> Result<u64, OperationsError> {
    let mut statement = tx.prepare(DIRECT_CANDIDATES_SQL)?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                [
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                ],
                count(row, 5, LABEL),
                count(row, 6, LABEL),
                row.get::<_, Option<i64>>(7)?.is_some(),
                row.get::<_, i64>(8)?,
                row.get::<_, String>(9)?,
                count(row, 10, LABEL),
                row.get::<_, i64>(11)?,
                row.get::<_, i64>(12)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut recorded = 0;
    for (ids, plan_revision, before, seated, decided_at_ms, state, revision, since, started) in rows
    {
        let [disposition, organization, team, mission, plan] = ids;
        let organization_id = OrganizationId::from_uuid(decode_uuid(organization)?)
            .map_err(|_| OperationsError::Corrupt(LABEL))?;
        let seat =
            seat::current(tx, organization_id).map_err(|_| OperationsError::Corrupt(LABEL))?;
        let (plan_id, plan_revision) = (decode_uuid(plan)?, plan_revision?);
        let obligations = obligations(tx, plan_id, plan_revision)?;
        let before = before?;
        let leaderless_since_start =
            state == "LEADERLESS" && revision? == before && since <= started;
        let facts = MissionResultFacts {
            seated_a_leader: seated,
            led_at_disposition_revision: leaderless_since_start,
            leader_since_ms: time(seat.seated_at_ms)?,
            plan_started_at_ms: time(started)?,
            obligations: &obligations,
        };
        if !poor_mission_result(&facts) {
            continue;
        }
        let mission_id = decode_uuid(mission)?;
        let kind = OrchestratorSignalKind::PoorDirectResult;
        let stored = StoredPoorDirectResult {
            team_id: decode_uuid(team)?,
            leadership_revision: before,
            mission_id,
            disposition_id: decode_uuid(disposition)?,
            plan_id,
            plan_revision,
            accepted_stars: obligations
                .iter()
                .filter(|(_, accepted)| *accepted)
                .map(|(stars, _)| stars)
                .sum(),
            total_stars: obligations.iter().map(|(stars, _)| stars).sum(),
            obligations: u64::try_from(obligations.len()).unwrap_or(u64::MAX),
            plan_started_at_ms: started,
            decided_at_ms,
        };
        let facts_json = serde_json::to_string(&stored).map_err(invariant(LABEL))?;
        let signal_id = Uuid::new_v5(
            &organization_id.into_uuid(),
            format!("orchestrator-signal:{}:{mission_id}", kind.as_str()).as_bytes(),
        );
        if insert(
            tx,
            &seat,
            signal_id,
            kind,
            mission_id,
            &facts_json,
            decided_at_ms,
        )? {
            recorded += 1;
        }
    }
    Ok(recorded)
}

/// `VERIFIER_STANDING_LOST`: the seat holder's mistakes since its verifier
/// baseline reach the threshold, the threshold mistake a fact after the
/// Organization's epoch. Its identity follows from the seat and the
/// baseline, so one baseline raises it at most once.
fn scan_standing(tx: &Transaction<'_>, now_ms: i64) -> Result<u64, OperationsError> {
    let mut statement = tx.prepare(SCANNED_ORGANIZATIONS_SQL)?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let threshold =
        usize::try_from(VERIFIER_MISTAKES_BEFORE_REPLACEMENT).map_err(invariant(LABEL))?;
    let mut recorded = 0;
    for (organization, enabled_at_ms) in rows {
        let organization_id = OrganizationId::from_uuid(decode_uuid(organization)?)
            .map_err(|_| OperationsError::Corrupt(LABEL))?;
        let seat =
            seat::current(tx, organization_id).map_err(|_| OperationsError::Corrupt(LABEL))?;
        let baseline_ms = seat::baseline(tx, &seat)?;
        let mistakes = seat::seat_mistakes(tx, &seat, baseline_ms)?;
        let Some(grounds) = mistakes.get(threshold.saturating_sub(1)) else {
            continue;
        };
        if threshold == 0 || grounds.fact_at_ms < enabled_at_ms {
            continue;
        }
        let stored = StoredStandingLost {
            baseline_ms,
            mistakes: mistakes
                .iter()
                .take(threshold)
                .map(|mistake| StoredMistake {
                    selection_id: mistake.selection_id,
                    team_id: mistake.team_id,
                    leader: mistake.leader.participation_id.into_uuid(),
                    selection_opened_at_ms: mistake.selection_opened_at_ms,
                    fact: mistake.fact.clone(),
                    fact_id: mistake.fact_id,
                    fact_at_ms: mistake.fact_at_ms,
                })
                .collect(),
        };
        let facts_json = serde_json::to_string(&stored).map_err(invariant(LABEL))?;
        let kind = OrchestratorSignalKind::VerifierStandingLost;
        let signal_id = Uuid::new_v5(
            &organization_id.into_uuid(),
            format!(
                "orchestrator-signal:{}:{}:{baseline_ms}",
                kind.as_str(),
                seat.revision
            )
            .as_bytes(),
        );
        if insert(
            tx,
            &seat,
            signal_id,
            kind,
            grounds.selection_id,
            &facts_json,
            now_ms.max(enabled_at_ms),
        )? {
            recorded += 1;
        }
    }
    Ok(recorded)
}

fn changed_one(changed: usize) -> Result<(), OperationsError> {
    if changed == 1 {
        Ok(())
    } else {
        Err(OperationsError::Corrupt(LABEL))
    }
}

fn close_pending(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    state: &str,
    reason: OrchestratorSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    changed_one(tx.execute(
        CLOSE_PENDING_SQL,
        params![signal_id.as_bytes(), state, reason.as_str(), now_ms],
    )?)
}

/// Dismiss every PENDING signal of the Organization.
pub(super) fn dismiss_pending(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    reason: OrchestratorSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    for signal in pending(tx, organization_id)? {
        close_pending(tx, signal.signal_id, "DISMISSED", reason, now_ms)?;
    }
    Ok(())
}

/// Close the OPENED signal of a decided vote with its outcome.
pub(super) fn close_opened(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    reason: OrchestratorSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    changed_one(tx.execute(
        CLOSE_KEEPING_STATE_SQL,
        params![signal_id.as_bytes(), reason.as_str(), now_ms, "OPENED"],
    )?)
}

/// Close the ESCALATED signal of a resolved review.
pub(super) fn close_escalated(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    reason: OrchestratorSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    changed_one(tx.execute(
        CLOSE_KEEPING_STATE_SQL,
        params![signal_id.as_bytes(), reason.as_str(), now_ms, "ESCALATED"],
    )?)
}

/// The vote a signal opened could not run: the signal is PENDING again
/// after a wait that doubles with every such void, and the Organization's
/// other PENDING signals wait as long.
pub(super) fn reopen_after_not_run(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    signal_id: Uuid,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let voided: i64 = tx.query_row(NOT_RUN_COUNT_SQL, params![signal_id.as_bytes()], |row| {
        row.get(0)
    })?;
    let before = u64::try_from(voided.saturating_sub(1)).unwrap_or(0);
    let after = i64::try_from(not_run_retry_after_ms(before, time(now_ms)?))
        .map_err(|_| OperationsError::Bounds(LABEL))?;
    changed_one(tx.execute(REOPEN_SQL, params![signal_id.as_bytes(), after])?)?;
    tx.execute(
        DEFER_PENDING_SQL,
        params![
            signal_id.as_bytes(),
            organization_id.into_uuid().as_bytes(),
            after
        ],
    )?;
    Ok(())
}

/// A PENDING signal as the step reads it.
pub(super) struct PendingSignal {
    pub(super) signal_id: Uuid,
    seat_revision: u64,
    orchestrator: crate::WorkspaceParticipationId,
    detected_at_ms: i64,
    retry_after_ms: Option<i64>,
}

pub(super) fn pending(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Vec<PendingSignal>, OperationsError> {
    let mut statement = connection.prepare(PENDING_SQL)?;
    let rows = statement
        .query_map(params![organization_id.into_uuid().as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                count(row, 1, LABEL),
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, Option<i64>>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(id, revision, orchestrator, detected_at_ms, retry_after_ms)| {
                Ok(PendingSignal {
                    signal_id: decode_uuid(id)?,
                    seat_revision: revision?,
                    orchestrator: decode_participation(orchestrator)?,
                    detected_at_ms,
                    retry_after_ms,
                })
            },
        )
        .collect()
}

/// The first rule that settles a PENDING signal without opening anything:
/// DISMISSED when the seat changed;
/// COVERED by a vote on the seat that was OPEN when it was detected and
/// then ran, by a PENDING replacement, or by a retention that came after
/// it. A signal detected during a vote still OPEN stays PENDING.
fn settle(
    tx: &Transaction<'_>,
    seat: &Seat,
    signal: &PendingSignal,
    replacement_pending: bool,
    retained_at_ms: Option<i64>,
    now_ms: i64,
) -> Result<bool, OperationsError> {
    let (state, reason) = if signal.seat_revision != seat.revision
        || signal.orchestrator != seat.actor.participation_id
    {
        ("DISMISSED", OrchestratorSignalCloseReason::SeatChanged)
    } else if tx
        .query_row(
            RAN_VOTE_SQL,
            params![
                seat.organization_id.into_uuid().as_bytes(),
                signed(seat.revision)?,
                signal.detected_at_ms
            ],
            |_| Ok(()),
        )
        .optional()?
        .is_some()
    {
        ("COVERED", OrchestratorSignalCloseReason::CoveredByOpenVote)
    } else if replacement_pending {
        (
            "COVERED",
            OrchestratorSignalCloseReason::CoveredByReplacement,
        )
    } else if retained_at_ms.is_some_and(|at_ms| at_ms > signal.detected_at_ms) {
        ("COVERED", OrchestratorSignalCloseReason::CoveredByRetention)
    } else {
        return Ok(false);
    };
    close_pending(tx, signal.signal_id, state, reason, now_ms)?;
    Ok(true)
}

/// Settle every PENDING signal a rule settles, then, with nothing
/// Organization-level OPEN and no replacement PENDING, act on the oldest
/// one due: the owner review when the seat was retained, else the vote,
/// the owner review for too few leaders, or nothing (no leader).
pub(super) fn step(
    tx: &Transaction<'_>,
    seat: &Seat,
    now_ms: i64,
) -> Result<Option<OrchestratorOpened>, OrganizationError> {
    let replacement_pending = seat::pending_replacement(tx, seat.organization_id)?.is_some();
    let retention = seat::retention(tx, seat)?;
    let mut due = None;
    for signal in pending(tx, seat.organization_id)? {
        if settle(
            tx,
            seat,
            &signal,
            replacement_pending,
            retention.map(|retention| retention.at_ms),
            now_ms,
        )? {
            continue;
        }
        if due.is_none() && signal.retry_after_ms.is_none_or(|after| after <= now_ms) {
            due = Some(signal);
        }
    }
    let Some(signal) = due else {
        return Ok(None);
    };
    if replacement_pending || anything_open(tx, seat.organization_id)? {
        return Ok(None);
    }
    let leaders = seat::leaders(tx, seat.organization_id)?;
    let counted = leaders.iter().filter(|leader| !leader.unresponsive).count();
    let ground = OrchestratorGround::Signal {
        retained: retention.is_some(),
    };
    let opening = orchestrator_opening(ground, leaders.len(), counted)
        .map_err(invariant("organization orchestrator opening"))?;
    Ok(match opening {
        OrchestratorOpening::Vote(thresholds) => {
            let motion_id = vote::open(
                tx,
                seat,
                Ground::Signal(signal.signal_id),
                &leaders,
                thresholds,
                now_ms,
            )?;
            changed_one(tx.execute(
                MARK_OPENED_SQL,
                params![signal.signal_id.as_bytes(), motion_id.as_bytes()],
            )?)?;
            Some(OrchestratorOpened {
                kind: OrchestratorSubjectKind::Motion,
                id: motion_id,
            })
        }
        OrchestratorOpening::Review(cause) => {
            let prior = match cause {
                OrchestratorReviewCause::RetainedBefore => retention.map(Prior::of),
                OrchestratorReviewCause::TooFewLeaders => None,
            };
            let decision_id = decisions::open(
                tx,
                seat.organization_id,
                &NewDecision {
                    decision_id: None,
                    kind: OrchestratorDecisionKind::Review,
                    cause: review_cause(cause),
                    seat_revision: seat.revision,
                    replacement_id: None,
                    signal_id: Some(signal.signal_id),
                    owner_grounds: None,
                    prior,
                    selection_id: None,
                    failed_rounds: None,
                },
                now_ms,
            )?;
            changed_one(tx.execute(
                MARK_ESCALATED_SQL,
                params![signal.signal_id.as_bytes(), decision_id.as_bytes()],
            )?)?;
            Some(OrchestratorOpened {
                kind: OrchestratorSubjectKind::OwnerDecision,
                id: decision_id,
            })
        }
        OrchestratorOpening::Nothing | OrchestratorOpening::NoTeamLeader => None,
    })
}

pub(super) const fn review_cause(cause: OrchestratorReviewCause) -> OrchestratorDecisionCause {
    match cause {
        OrchestratorReviewCause::RetainedBefore => OrchestratorDecisionCause::RetainedBefore,
        OrchestratorReviewCause::TooFewLeaders => OrchestratorDecisionCause::TooFewLeaders,
    }
}
