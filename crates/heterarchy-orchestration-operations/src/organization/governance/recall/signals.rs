//! Recall signals: the epoch-bounded scan of DECIDED dispositions for a
//! poor mission result (and, in the same transaction, the Organization's
//! Orchestrator signals), and the per-Team signal step that dismisses,
//! covers, opens a recall for or escalates a PENDING signal.

use std::collections::HashSet;

use heterarchy_orchestration_policy::organization_governance::recall::{
    MissionResultFacts, not_run_retry_after_ms, poor_mission_result,
};
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};
use crate::{OperationsError, TeamState};

use super::super::super::mission::decode_uuid;
use super::super::super::teams::load_team_view;
use super::super::super::time;
use super::super::super::types::{
    OrganizationError, OrganizationId, OrganizationTeamLeadershipState, OrganizationTeamView,
};
use super::super::GovernanceContext;
use super::super::motions::{RecallOpening, freeze_electorate, insert_recall};
use super::super::orchestrator::signals as orchestrator_signals;
use super::super::projection::count;
use super::super::succession::OwnerDecisionKind;
use super::super::succession::owner::{self, open_decision_id};
use super::projection::pending_signals;
use super::review;
use super::types::{
    RecallReviewCause, RecallSignalCloseReason, RecallSignalKind, RecallSignalStep,
    RecallSignalView,
};

const LABEL: &str = "organization recall signal";

const INSERT_EPOCHS_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_recall_signal_epochs(organization_id,enabled_at_ms,scanned_through_ms) SELECT r.organization_id,?1,?1 FROM ops_org_registry AS r JOIN ops_org_workspace_links AS wl ON wl.organization_id=r.organization_id WHERE r.state='ACTIVE' AND NOT EXISTS(SELECT 1 FROM ops_org_recall_signal_epochs AS e WHERE e.organization_id=r.organization_id)",
)
.as_str();
/// DECIDED dispositions of an ACTIVE Team's started plans, from the
/// Organization's scan mark on (inclusive, so a disposition recorded in the
/// mark's millisecond after the last scan is still seen), without a signal
/// of their Mission yet, with the Team's current leadership.
const CANDIDATES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.disposition_id,d.organization_id,d.team_id,d.mission_id,d.plan_id,d.plan_revision,d.leadership_revision_before,d.leadership_revision_after,d.recorded_at_ms,l.state,l.revision,l.leader_participation_id,l.updated_at_ms,pl.started_at_ms FROM ops_org_mission_dispositions AS d JOIN ops_org_registry AS r ON r.organization_id=d.organization_id JOIN ops_org_workspace_links AS wl ON wl.organization_id=r.organization_id JOIN ops_org_recall_signal_epochs AS e ON e.organization_id=d.organization_id JOIN ops_org_team_leadership AS l ON l.organization_id=d.organization_id AND l.team_id=d.team_id JOIN ops_teams AS ot ON ot.workspace_id=d.organization_id AND ot.team_id=d.team_id JOIN ops_org_mission_plans AS pl ON pl.plan_id=d.plan_id WHERE r.state='ACTIVE' AND d.kind='DECIDED' AND d.recorded_at_ms>=e.scanned_through_ms AND ot.state='ACTIVE' AND pl.started_at_ms IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ops_org_recall_signals AS s WHERE s.organization_id=d.organization_id AND s.team_id=d.team_id AND s.kind='POOR_MISSION_RESULT' AND s.grounds_key=d.mission_id) ORDER BY d.recorded_at_ms,d.disposition_id",
)
.as_str();
/// Advance every Organization's scan mark to its newest DECIDED
/// disposition, all of which the scan in the same transaction has just
/// judged: what a scan judged is never judged again, except a disposition
/// in the mark's own millisecond.
const ADVANCE_MARKS_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signal_epochs SET scanned_through_ms=(SELECT MAX(d.recorded_at_ms) FROM ops_org_mission_dispositions AS d WHERE d.organization_id=ops_org_recall_signal_epochs.organization_id AND d.kind='DECIDED') WHERE EXISTS(SELECT 1 FROM ops_org_mission_dispositions AS d WHERE d.organization_id=ops_org_recall_signal_epochs.organization_id AND d.kind='DECIDED' AND d.recorded_at_ms>ops_org_recall_signal_epochs.scanned_through_ms)",
)
.as_str();
/// `(stars, accepted)` of every obligation of a plan revision: accepted is
/// the obligation's latest verdict.
const OBLIGATIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT o.weight,CASE WHEN (SELECT v.verdict FROM ops_org_mission_verdicts AS v WHERE v.plan_id=o.plan_id AND v.revision=o.revision AND v.obligation_id=o.obligation_id ORDER BY v.sequence DESC LIMIT 1)='ACCEPTED' THEN 1 ELSE 0 END FROM ops_org_mission_obligations AS o WHERE o.plan_id=?1 AND o.revision=?2 ORDER BY o.obligation_id",
)
.as_str();
const INSERT_SIGNAL_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_recall_signals(signal_id,organization_id,team_id,kind,grounds_key,leader_participation_id,leadership_revision,facts_json,detected_at_ms,state) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'PENDING')",
)
.as_str();
const CLOSE_PENDING_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET state=?2,close_reason=?3,closed_at_ms=MAX(detected_at_ms,?4),retry_after_ms=NULL WHERE signal_id=?1 AND closed_at_ms IS NULL",
)
.as_str();
const CLOSE_KEEPING_STATE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET close_reason=?2,closed_at_ms=MAX(detected_at_ms,?3) WHERE signal_id=?1 AND state=?4 AND closed_at_ms IS NULL",
)
.as_str();
const MARK_OPENED_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET state='OPENED',motion_id=?2,retry_after_ms=NULL WHERE signal_id=?1 AND state='PENDING'",
)
.as_str();
const MARK_ESCALATED_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET state='ESCALATED',decision_id=?2,retry_after_ms=NULL WHERE signal_id=?1 AND state='PENDING'",
)
.as_str();
const SET_RETRY_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET retry_after_ms=?2 WHERE signal_id=?1 AND state='PENDING'",
)
.as_str();
const REOPEN_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET state='PENDING',retry_after_ms=?2 WHERE signal_id=?1 AND state='OPENED'",
)
.as_str();
/// The other PENDING signals of the Team wait at least as long as the one
/// whose recall could not run.
const DEFER_TEAM_PENDING_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET retry_after_ms=?2 WHERE state='PENDING' AND signal_id!=?1 AND (retry_after_ms IS NULL OR retry_after_ms<?2) AND organization_id=(SELECT o.organization_id FROM ops_org_recall_signals AS o WHERE o.signal_id=?1) AND team_id=(SELECT o.team_id FROM ops_org_recall_signals AS o WHERE o.signal_id=?1)",
)
.as_str();
const NOT_RUN_COUNT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_proceedings WHERE scope='TEAM_RECALL' AND signal_id=?1 AND void_cause='NOT_RUN'",
)
.as_str();
const RECALLS_OF_SIGNAL_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_proceedings WHERE scope='TEAM_RECALL' AND signal_id=?1",
)
.as_str();
const OPEN_RECALL_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_motions WHERE organization_id=?1 AND team_id=?2 AND state='OPEN'",
)
.as_str();
/// A recall vote of the leadership revision that was OPEN when the signal
/// was detected and then ran: closed RETAINED or RECALLED, either origin.
/// A recall that ended VOIDED (`NOT_RUN` or moot) covers nothing.
const RAN_RECALL_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_motions WHERE organization_id=?1 AND team_id=?2 AND kind='RECALL' AND state='CLOSED' AND outcome IN('RETAINED','RECALLED') AND leadership_revision_at_open=?3 AND opened_at_ms<=?4 AND closed_at_ms>?4 LIMIT 1",
)
.as_str();
const OPEN_SELECTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_successor_selections WHERE organization_id=?1 AND team_id=?2 AND state='OPEN'",
)
.as_str();
const ANY_OPEN_DECISION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_owner_decisions WHERE organization_id=?1 AND team_id=?2 AND state='OPEN'",
)
.as_str();
/// The latest retention under a leadership revision: a SIGNAL recall
/// closed RETAINED (kind 0), or the owner's KEEP of a recall review
/// (kind 1). An `OWNER_REQUEST` vote is no retention.
const LATEST_RETENTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.kind,r.id,r.closed_at_ms FROM (SELECT 0 AS kind,m.motion_id AS id,m.closed_at_ms AS closed_at_ms FROM ops_org_motions AS m JOIN ops_org_proceedings AS p ON p.motion_id=m.motion_id WHERE m.organization_id=?1 AND m.team_id=?2 AND p.origin='SIGNAL' AND m.state='CLOSED' AND m.outcome='RETAINED' AND m.leadership_revision_at_open=?3 UNION ALL SELECT 1 AS kind,d.decision_id AS id,d.closed_at_ms AS closed_at_ms FROM ops_org_owner_decisions AS d WHERE d.organization_id=?1 AND d.team_id=?2 AND d.kind='RECALL_REVIEW' AND d.state='RESOLVED' AND d.resolution='KEEP' AND d.leadership_revision_at_open=?3) AS r ORDER BY r.closed_at_ms DESC,r.kind DESC LIMIT 1",
)
.as_str();

/// Ensure every Organization has its signal epoch, then record a PENDING
/// signal for every new poor mission result and advance the scan marks;
/// returns how many it recorded. Idempotent: a Mission is grounds at most
/// once per Team.
pub(super) fn scan(tx: &Transaction<'_>, now_ms: i64) -> Result<u64, OperationsError> {
    tx.execute(INSERT_EPOCHS_SQL, params![now_ms])?;
    let mut statement = tx.prepare(CANDIDATES_SQL)?;
    let candidates = statement
        .query_map([], |row| {
            Ok(Candidate {
                disposition: row.get(0)?,
                organization: row.get(1)?,
                team: row.get(2)?,
                mission: row.get(3)?,
                plan: row.get(4)?,
                plan_revision: count(row, 5, LABEL),
                revision_before: count(row, 6, LABEL),
                seated: row.get::<_, Option<i64>>(7)?.is_some(),
                decided_at_ms: row.get(8)?,
                leadership_state: row.get(9)?,
                leadership_revision: count(row, 10, LABEL),
                leader: row.get(11)?,
                leader_since_ms: row.get(12)?,
                started_at_ms: row.get(13)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut recorded = 0_u64;
    let mut grounds = HashSet::new();
    for candidate in candidates {
        if record(tx, candidate, &mut grounds)? {
            recorded += 1;
        }
    }
    // The Organization-level scan reads the same marks: it runs before
    // they advance.
    recorded += orchestrator_signals::scan(tx, now_ms)?;
    tx.execute(ADVANCE_MARKS_SQL, params![])?;
    Ok(recorded)
}

/// One DECIDED disposition as the scan reads it.
struct Candidate {
    disposition: Vec<u8>,
    organization: Vec<u8>,
    team: Vec<u8>,
    mission: Vec<u8>,
    plan: Vec<u8>,
    plan_revision: Result<u64, OperationsError>,
    revision_before: Result<u64, OperationsError>,
    seated: bool,
    decided_at_ms: i64,
    leadership_state: String,
    leadership_revision: Result<u64, OperationsError>,
    leader: Option<Vec<u8>>,
    leader_since_ms: i64,
    started_at_ms: i64,
}

/// Judge one disposition and record its signal when it is a poor result.
fn record(
    tx: &Transaction<'_>,
    candidate: Candidate,
    grounds: &mut HashSet<(Uuid, Uuid)>,
) -> Result<bool, OperationsError> {
    let plan_revision = candidate.plan_revision?;
    let leadership_revision = candidate.leadership_revision?;
    let team_id = decode_uuid(candidate.team)?;
    let mission_id = decode_uuid(candidate.mission)?;
    if !grounds.insert((team_id, mission_id)) {
        return Ok(false);
    }
    let plan_id = decode_uuid(candidate.plan)?;
    let obligations = obligations(tx, plan_id, plan_revision)?;
    let led = OrganizationTeamLeadershipState::decode(&candidate.leadership_state)?
        == OrganizationTeamLeadershipState::Active
        && leadership_revision == candidate.revision_before?;
    let facts = MissionResultFacts {
        seated_a_leader: candidate.seated,
        led_at_disposition_revision: led,
        leader_since_ms: time(candidate.leader_since_ms)?,
        plan_started_at_ms: time(candidate.started_at_ms)?,
        obligations: &obligations,
    };
    if !poor_mission_result(&facts) {
        return Ok(false);
    }
    let leader = candidate.leader.ok_or(OperationsError::Corrupt(LABEL))?;
    let kind = RecallSignalKind::PoorMissionResult;
    let signal_id = Uuid::new_v5(
        &team_id,
        format!("recall-signal:{}:{mission_id}", kind.as_str()).as_bytes(),
    );
    let accepted: u64 = obligations
        .iter()
        .filter(|(_, accepted)| *accepted)
        .map(|(stars, _)| stars)
        .sum();
    let total: u64 = obligations.iter().map(|(stars, _)| stars).sum();
    let facts_json = serde_json::json!({
        "missionId": mission_id,
        "dispositionId": decode_uuid(candidate.disposition)?,
        "planId": plan_id,
        "planRevision": plan_revision,
        "acceptedStars": accepted,
        "totalStars": total,
        "obligations": obligations.len(),
        "planStartedAtMs": candidate.started_at_ms,
        "decidedAtMs": candidate.decided_at_ms,
    })
    .to_string();
    tx.execute(
        INSERT_SIGNAL_SQL,
        params![
            signal_id.as_bytes(),
            candidate.organization,
            team_id.as_bytes(),
            kind.as_str(),
            mission_id.as_bytes(),
            leader,
            signed(leadership_revision)?,
            facts_json,
            candidate.decided_at_ms,
        ],
    )?;
    Ok(true)
}

pub(in crate::organization::governance) fn obligations(
    tx: &Transaction<'_>,
    plan_id: Uuid,
    revision: u64,
) -> Result<Vec<(u64, bool)>, OperationsError> {
    let mut statement = tx.prepare(OBLIGATIONS_SQL)?;
    let rows = statement
        .query_map(params![plan_id.as_bytes(), signed(revision)?], |row| {
            Ok((count(row, 0, LABEL), row.get::<_, i64>(1)? == 1))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(stars, accepted)| Ok((stars?, accepted)))
        .collect()
}

/// Close a signal that is still PENDING (or OPENED, ESCALATED) as
/// DISMISSED.
pub(super) fn dismiss(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    reason: RecallSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    tx.execute(
        CLOSE_PENDING_SQL,
        params![signal_id.as_bytes(), "DISMISSED", reason.as_str(), now_ms],
    )?;
    Ok(())
}

fn cover(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    reason: RecallSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    if tx.execute(
        CLOSE_PENDING_SQL,
        params![signal_id.as_bytes(), "COVERED", reason.as_str(), now_ms],
    )? != 1
    {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

/// Close the OPENED signal of a decided recall with its outcome.
pub(super) fn close_opened(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    reason: RecallSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    if tx.execute(
        CLOSE_KEEPING_STATE_SQL,
        params![signal_id.as_bytes(), reason.as_str(), now_ms, "OPENED"],
    )? != 1
    {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

/// Close the ESCALATED signal of a resolved recall review.
pub(super) fn close_escalated(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    reason: RecallSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    if tx.execute(
        CLOSE_KEEPING_STATE_SQL,
        params![signal_id.as_bytes(), reason.as_str(), now_ms, "ESCALATED"],
    )? != 1
    {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

/// The recall a signal opened could not run: the signal is PENDING again,
/// retried after a wait that doubles with every such void, and the Team's
/// other PENDING signals (those it would have covered) wait as long.
pub(super) fn reopen_after_not_run(
    tx: &Transaction<'_>,
    signal_id: Uuid,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let voided: i64 = tx.query_row(NOT_RUN_COUNT_SQL, params![signal_id.as_bytes()], |row| {
        row.get(0)
    })?;
    // The void just recorded is not an earlier one.
    let before = u64::try_from(voided.saturating_sub(1)).unwrap_or(0);
    let after = not_run_retry_after_ms(before, time(now_ms)?);
    let after = i64::try_from(after).map_err(|_| OperationsError::Bounds(LABEL))?;
    if tx.execute(REOPEN_SQL, params![signal_id.as_bytes(), after])? != 1 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    tx.execute(DEFER_TEAM_PENDING_SQL, params![signal_id.as_bytes(), after])?;
    Ok(())
}

/// A retention under a leadership revision.
#[derive(Clone, Copy)]
pub(super) enum Retention {
    Motion(Uuid),
    Decision(Uuid),
}

fn latest_retention(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    leadership_revision: u64,
) -> Result<Option<(Retention, i64)>, OperationsError> {
    let row = connection
        .query_row(
            LATEST_RETENTION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                signed(leadership_revision)?
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    row.map(|(kind, id, closed_at_ms)| {
        let id = decode_uuid(id)?;
        let retention = if kind == 0 {
            Retention::Motion(id)
        } else {
            Retention::Decision(id)
        };
        Ok((retention, closed_at_ms))
    })
    .transpose()
}

fn exists(
    connection: &Connection,
    sql: &str,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<bool, OperationsError> {
    Ok(connection
        .query_row(
            sql,
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |_| Ok(()),
        )
        .optional()?
        .is_some())
}

/// The first rule that settles a PENDING signal without opening anything:
/// DISMISSED when its leadership no longer leads (or the Team retired),
/// COVERED by a recall vote that was OPEN when it was detected and then
/// ran, or by a retention that closed after it was detected. A signal
/// detected during a recall that is still OPEN stays PENDING.
fn settle(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team: &OrganizationTeamView,
    signal: &RecallSignalView,
    now_ms: i64,
) -> Result<bool, OperationsError> {
    if team.team().state() != TeamState::Active {
        dismiss(
            tx,
            signal.signal_id,
            RecallSignalCloseReason::TeamRetired,
            now_ms,
        )?;
        return Ok(true);
    }
    let leadership = team.leadership();
    if leadership.revision() != signal.leadership_revision
        || leadership.leader().map(|leader| leader.participation_id)
            != Some(signal.leader_participation_id)
    {
        dismiss(
            tx,
            signal.signal_id,
            RecallSignalCloseReason::LeadershipChanged,
            now_ms,
        )?;
        return Ok(true);
    }
    let team_id = team.team().team_id();
    let ran = tx
        .query_row(
            RAN_RECALL_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                signed(signal.leadership_revision)?,
                signal.detected_at_ms
            ],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if ran {
        cover(
            tx,
            signal.signal_id,
            RecallSignalCloseReason::CoveredByOpenRecall,
            now_ms,
        )?;
        return Ok(true);
    }
    if let Some((_, closed_at_ms)) =
        latest_retention(tx, organization_id, team_id, signal.leadership_revision)?
        && closed_at_ms > signal.detected_at_ms
    {
        cover(
            tx,
            signal.signal_id,
            RecallSignalCloseReason::CoveredByRetention,
            now_ms,
        )?;
        return Ok(true);
    }
    Ok(false)
}

/// Escalate a PENDING signal to the owner as a recall review.
fn escalate(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    signal: &RecallSignalView,
    cause: RecallReviewCause,
    prior: Option<Retention>,
    now_ms: i64,
) -> Result<RecallSignalStep, OrganizationError> {
    let kind = OwnerDecisionKind::RecallReview;
    owner::open(
        tx,
        organization_id,
        team_id,
        kind,
        signal.leadership_revision,
        None,
        now_ms,
    )?;
    let decision_id = open_decision_id(tx, organization_id, team_id, kind)?
        .ok_or(OperationsError::Corrupt(LABEL))?;
    review::insert(tx, organization_id, decision_id, signal, cause, prior)?;
    if tx.execute(
        MARK_ESCALATED_SQL,
        params![signal.signal_id.as_bytes(), decision_id.as_bytes()],
    )? != 1
    {
        return Err(OperationsError::Corrupt(LABEL).into());
    }
    Ok(RecallSignalStep::Escalated { decision_id })
}

/// Open a SIGNAL recall for a PENDING signal, wait for tenure, or escalate
/// a Team too small to vote.
fn open_for(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team: &OrganizationTeamView,
    signal: &RecallSignalView,
    now_ms: i64,
) -> Result<RecallSignalStep, OrganizationError> {
    let team_id = team.team().team_id();
    let earlier: i64 = tx.query_row(
        RECALLS_OF_SIGNAL_SQL,
        params![signal.signal_id.as_bytes()],
        |row| row.get(0),
    )?;
    let motion_id = Uuid::new_v5(
        &team_id,
        format!("recall:{}:{}", signal.signal_id, earlier + 1).as_bytes(),
    );
    let context = GovernanceContext {
        tx,
        organization_id,
        team,
        motion_id,
        request_id: Uuid::new_v5(&motion_id, b"recall-open"),
        now_ms,
    };
    let electorate = freeze_electorate(&context, signal.leader_participation_id)?;
    if electorate.counted >= 2 {
        insert_recall(
            &context,
            &electorate,
            signal.leader_participation_id,
            RecallOpening::Signal(signal.signal_id),
        )?;
        if tx.execute(
            MARK_OPENED_SQL,
            params![signal.signal_id.as_bytes(), motion_id.as_bytes()],
        )? != 1
        {
            return Err(OperationsError::Corrupt(LABEL).into());
        }
        return Ok(RecallSignalStep::Opened { motion_id });
    }
    if let Some(retry_after_ms) = electorate.reaches_two_at()? {
        tx.execute(
            SET_RETRY_SQL,
            params![signal.signal_id.as_bytes(), retry_after_ms],
        )?;
        return Ok(RecallSignalStep::Waiting { retry_after_ms });
    }
    escalate(
        tx,
        organization_id,
        team_id,
        signal,
        RecallReviewCause::TeamTooSmall,
        None,
        now_ms,
    )
}

/// The signal step of one Team: supersede a review that no longer
/// applies, settle every PENDING signal that a rule settles, then act on
/// the oldest one due when nothing is OPEN for the Team.
pub(super) fn step(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    now_ms: i64,
) -> Result<RecallSignalStep, OrganizationError> {
    let team =
        load_team_view(tx, organization_id, team_id)?.ok_or(OrganizationError::TeamNotFound)?;
    review::supersede_stale(tx, organization_id, &team, now_ms)?;
    let mut due = None;
    for signal in pending_signals(tx, organization_id, team_id)? {
        if settle(tx, organization_id, &team, &signal, now_ms)? {
            continue;
        }
        if due.is_none() && signal.retry_after_ms.is_none_or(|after| after <= now_ms) {
            due = Some(signal);
        }
    }
    let Some(signal) = due else {
        return Ok(RecallSignalStep::Idle);
    };
    if exists(tx, OPEN_RECALL_SQL, organization_id, team_id)?
        || exists(tx, OPEN_SELECTION_SQL, organization_id, team_id)?
        || exists(tx, ANY_OPEN_DECISION_SQL, organization_id, team_id)?
    {
        return Ok(RecallSignalStep::Idle);
    }
    if let Some((prior, _)) =
        latest_retention(tx, organization_id, team_id, signal.leadership_revision)?
    {
        return escalate(
            tx,
            organization_id,
            team_id,
            &signal,
            RecallReviewCause::RetainedBefore,
            Some(prior),
            now_ms,
        );
    }
    open_for(tx, organization_id, &team, &signal, now_ms)
}

/// Dismiss every PENDING signal of the Team.
pub(super) fn dismiss_pending(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    team_id: Uuid,
    reason: RecallSignalCloseReason,
    now_ms: i64,
) -> Result<(), OperationsError> {
    for signal in pending_signals(tx, organization_id, team_id)? {
        dismiss(tx, signal.signal_id, reason, now_ms)?;
    }
    Ok(())
}
