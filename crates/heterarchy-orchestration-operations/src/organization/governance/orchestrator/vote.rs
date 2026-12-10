//! The leaders' vote on the Orchestrator: opened with its electorate
//! (every ACTIVE leader, COUNTED or UNRESPONSIVE) and thresholds frozen,
//! run by the shared proceedings (`Subject::Orchestrator`), and closed
//! here (hook 4): REPLACE opens the replacement and its first round in the
//! same transaction, RETAINED retains the seat (a SIGNAL vote counts for
//! the retention rule), a vote nobody's turn ever started for is VOIDED
//! `NOT_RUN` and its signal waits again. It is never moot: an archived
//! Organization has nothing open.

use heterarchy_orchestration_policy::organization_governance::recall::{
    RecallTally, RecallThresholds, recall_deadlines,
};
use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, Transaction, params};

use super::super::super::mission::decode_uuid;
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::super::{invariant, time};
use super::super::projection::count;
use super::super::recall::proceedings::{
    Subject, load_proceedings, plan_subject, set_not_run, settle, tally_counts,
};
use super::super::recall::{RecallExclusionReason, RecallOrigin, RecallPlan};
use super::super::types::MotionTally;
use super::seat::{Leader, Seat};
use super::types::{
    OrchestratorDecided, OrchestratorMotionOutcome, OrchestratorOpened,
    OrchestratorSignalCloseReason, OrchestratorVoidReason, ReplacementCauseKind,
};
use super::{selection, signals};

const LABEL: &str = "organization orchestrator vote";

const VOTES_OF_SIGNAL_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_proceedings WHERE scope='ORCHESTRATOR' AND signal_id=?1",
)
.as_str();
const INSERT_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_motions(motion_id,organization_id,seat_revision,subject_participation_id,state,electorate_count,required_quorum,minimum_yes_votes,opened_at_ms) VALUES(?1,?2,?3,?4,'OPEN',?5,?6,?7,?8)",
)
.as_str();
const INSERT_ELECTOR_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_orchestrator_electorate(motion_id,participation_id,organization_id,team_id,leadership_revision_at_open,standing) VALUES(?1,?2,?3,?4,?5,?6)",
)
.as_str();
const INSERT_PROCEEDINGS_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_proceedings(subject_id,organization_id,scope,motion_id,origin,signal_id,owner_grounds,phase,opinions_deadline_ms,ballots_deadline_ms) VALUES(?1,?2,'ORCHESTRATOR',NULL,?3,?4,?5,'OPINIONS',?6,?7)",
)
.as_str();
const INSERT_EXCLUSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_proceeding_exclusions(subject_id,participation_id,organization_id,reason) VALUES(?1,?2,?3,?4)",
)
.as_str();
const OPEN_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT motion_id,electorate_count,required_quorum,minimum_yes_votes FROM ops_org_orchestrator_motions WHERE organization_id=?1 AND state='OPEN'",
)
.as_str();
const CLOSE_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_motions SET state='CLOSED',closed_at_ms=MAX(opened_at_ms,?2),outcome=?3,void_reason=?4,yes_count=?5,no_count=?6,abstain_count=?7,absent_count=?8 WHERE motion_id=?1 AND state='OPEN'",
)
.as_str();

/// What opens a vote.
#[derive(Debug, Clone, Copy)]
pub(super) enum Ground<'a> {
    Signal(Uuid),
    Owner {
        request_id: Uuid,
        grounds: Option<&'a str>,
    },
}

/// The identity of the vote a ground opens: the owner's request names it,
/// a signal's `n`-th vote follows from the signal.
pub(super) fn motion_id(
    tx: &Connection,
    organization_id: OrganizationId,
    ground: Ground<'_>,
) -> Result<Uuid, OperationsError> {
    let organization = organization_id.into_uuid();
    Ok(match ground {
        Ground::Signal(signal_id) => {
            let earlier: i64 =
                tx.query_row(VOTES_OF_SIGNAL_SQL, params![signal_id.as_bytes()], |row| {
                    row.get(0)
                })?;
            Uuid::new_v5(
                &organization,
                format!("orchestrator-vote:{signal_id}:{}", earlier + 1).as_bytes(),
            )
        }
        Ground::Owner { request_id, .. } => Uuid::new_v5(
            &organization,
            format!("orchestrator-vote:request:{request_id}").as_bytes(),
        ),
    })
}

/// Open the vote with its frozen electorate, thresholds, proceedings and
/// exclusions; returns its identity.
pub(super) fn open(
    tx: &Transaction<'_>,
    seat: &Seat,
    ground: Ground<'_>,
    leaders: &[Leader],
    thresholds: RecallThresholds,
    now_ms: i64,
) -> Result<Uuid, OrganizationError> {
    let organization = seat.organization_id.into_uuid();
    let motion_id = motion_id(tx, seat.organization_id, ground)?;
    let size = |value: usize| signed(u64::try_from(value).unwrap_or(u64::MAX));
    tx.execute(
        INSERT_MOTION_SQL,
        params![
            motion_id.as_bytes(),
            organization.as_bytes(),
            signed(seat.revision)?,
            seat.actor.participation_id.into_uuid().as_bytes(),
            size(thresholds.electorate_count)?,
            size(thresholds.required_quorum)?,
            size(thresholds.minimum_yes_votes)?,
            now_ms,
        ],
    )?;
    for leader in leaders {
        tx.execute(
            INSERT_ELECTOR_SQL,
            params![
                motion_id.as_bytes(),
                leader.actor.participation_id.into_uuid().as_bytes(),
                organization.as_bytes(),
                leader.team_id.as_bytes(),
                signed(leader.leadership_revision)?,
                leader.standing().as_str(),
            ],
        )?;
    }
    let (opinions_deadline, ballots_deadline) =
        recall_deadlines(time(now_ms)?).map_err(invariant(LABEL))?;
    let (origin, signal_id, grounds) = match ground {
        Ground::Signal(signal_id) => (RecallOrigin::Signal, Some(signal_id), None),
        Ground::Owner { grounds, .. } => (RecallOrigin::OwnerRequest, None, grounds.map(str::trim)),
    };
    tx.execute(
        INSERT_PROCEEDINGS_SQL,
        params![
            motion_id.as_bytes(),
            organization.as_bytes(),
            origin.as_str(),
            signal_id.map(Uuid::into_bytes),
            grounds,
            signed(opinions_deadline)?,
            signed(ballots_deadline)?,
        ],
    )?;
    for leader in leaders.iter().filter(|leader| leader.unresponsive) {
        tx.execute(
            INSERT_EXCLUSION_SQL,
            params![
                motion_id.as_bytes(),
                leader.actor.participation_id.into_uuid().as_bytes(),
                organization.as_bytes(),
                RecallExclusionReason::Unresponsive.as_str(),
            ],
        )?;
    }
    Ok(motion_id)
}

/// The Organization's OPEN vote.
struct OpenVote {
    motion_id: Uuid,
    electorate_count: u64,
    thresholds: RecallThresholds,
}

fn open_vote(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Option<OpenVote>, OperationsError> {
    let row = connection
        .query_row(
            OPEN_MOTION_SQL,
            params![organization_id.into_uuid().as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    count(row, 1, LABEL),
                    count(row, 2, LABEL),
                    count(row, 3, LABEL),
                ))
            },
        )
        .optional()?;
    let Some((motion, electorate, quorum, minimum)) = row else {
        return Ok(None);
    };
    let size = |value: u64| usize::try_from(value).map_err(|_| OperationsError::Corrupt(LABEL));
    let electorate_count = electorate?;
    Ok(Some(OpenVote {
        motion_id: decode_uuid(motion)?,
        electorate_count,
        thresholds: RecallThresholds {
            electorate_count: size(electorate_count)?,
            required_quorum: size(quorum?)?,
            minimum_yes_votes: size(minimum?)?,
        },
    }))
}

fn close(
    tx: &Transaction<'_>,
    motion_id: Uuid,
    outcome: OrchestratorMotionOutcome,
    void_reason: Option<OrchestratorVoidReason>,
    tally: Option<MotionTally>,
    now_ms: i64,
) -> Result<(), OperationsError> {
    let part = |value: fn(&MotionTally) -> u64| tally.as_ref().map(value).map(signed).transpose();
    let changed = tx.execute(
        CLOSE_SQL,
        params![
            motion_id.as_bytes(),
            now_ms,
            outcome.as_str(),
            void_reason.map(OrchestratorVoidReason::as_str),
            part(|tally| tally.yes_count)?,
            part(|tally| tally.no_count)?,
            part(|tally| tally.abstain_count)?,
            part(|tally| tally.absent_count)?,
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt(LABEL));
    }
    Ok(())
}

/// What closing the vote did.
pub(super) struct VoteClosed {
    pub(super) decided: OrchestratorDecided,
    pub(super) opened: Option<OrchestratorOpened>,
    pub(super) cancelled_runs: Vec<Uuid>,
}

/// Close the OPEN vote once the shared proceedings settled it (the ballots
/// deadline, or nothing left to wait for).
pub(super) fn close_due(
    tx: &Transaction<'_>,
    seat: &Seat,
    now_ms: i64,
) -> Result<Option<VoteClosed>, OrganizationError> {
    let organization_id = seat.organization_id;
    let Some(vote) = open_vote(tx, organization_id)? else {
        return Ok(None);
    };
    let motion_id = vote.motion_id;
    let proceedings = load_proceedings(tx, motion_id)?.ok_or(OperationsError::Corrupt(LABEL))?;
    let decided = |outcome| OrchestratorDecided::Motion { motion_id, outcome };
    let subject = Subject::Orchestrator {
        organization_id,
        motion_id,
    };
    let Some(settled) = settle(tx, subject, proceedings, vote.thresholds, now_ms)? else {
        return Ok(None);
    };
    let counts = tally_counts(settled.acts, vote.electorate_count)?;
    let mut opened = None;
    let outcome = match settled.tally {
        RecallTally::NotRun => {
            let reason = OrchestratorVoidReason::NotRun;
            close(
                tx,
                motion_id,
                OrchestratorMotionOutcome::Voided,
                Some(reason),
                None,
                now_ms,
            )?;
            set_not_run(tx, motion_id)?;
            if let Some(signal_id) = proceedings.signal_id {
                signals::reopen_after_not_run(tx, organization_id, signal_id, now_ms)?;
            }
            OrchestratorMotionOutcome::Voided
        }
        RecallTally::Recalled => {
            let outcome = OrchestratorMotionOutcome::Replace;
            close(tx, motion_id, outcome, None, Some(counts), now_ms)?;
            if let Some(signal_id) = proceedings.signal_id {
                signals::close_opened(
                    tx,
                    signal_id,
                    OrchestratorSignalCloseReason::Replaced,
                    now_ms,
                )?;
            }
            let replacement_id = selection::open_replacement(
                tx,
                seat,
                ReplacementCauseKind::Motion,
                motion_id,
                now_ms,
            )?;
            opened = selection::open_next(tx, seat, replacement_id, now_ms)?;
            outcome
        }
        RecallTally::Retained => {
            let outcome = OrchestratorMotionOutcome::Retained;
            close(tx, motion_id, outcome, None, Some(counts), now_ms)?;
            if let Some(signal_id) = proceedings.signal_id {
                signals::close_opened(
                    tx,
                    signal_id,
                    OrchestratorSignalCloseReason::Retained,
                    now_ms,
                )?;
            }
            outcome
        }
    };
    Ok(Some(VoteClosed {
        decided: decided(outcome),
        opened,
        cancelled_runs: settled.cancelled_runs,
    }))
}

/// Plan the turns the OPEN vote's phase needs.
pub(super) fn plan(
    tx: &Transaction<'_>,
    organization_id: OrganizationId,
    now_ms: i64,
) -> Result<Option<RecallPlan>, OrganizationError> {
    let Some(vote) = open_vote(tx, organization_id)? else {
        return Ok(None);
    };
    let proceedings =
        load_proceedings(tx, vote.motion_id)?.ok_or(OperationsError::Corrupt(LABEL))?;
    let subject = Subject::Orchestrator {
        organization_id,
        motion_id: vote.motion_id,
    };
    Ok(Some(plan_subject(tx, subject, proceedings, now_ms)?))
}
