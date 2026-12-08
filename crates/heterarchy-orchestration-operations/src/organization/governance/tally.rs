//! Closing a motion: void a moot motion at any time, otherwise tally the
//! frozen electorate from the deadline and apply the leadership transition
//! with a revision CAS in the same transaction as the motion row.

use heterarchy_orchestration_policy::organization_governance::{
    EffectiveElectionBallot, ElectionScope, ElectionTally, ElectionTallyInput, ElectionTallyStatus,
    ElectionVote, RecallGovernanceDisposition, classify_recall_disposition, tally_election,
};

use crate::catalog::signed;
use crate::pg_db::params;
use crate::{OperationsError, TeamState, WorkspaceParticipationId};

use super::super::types::OrganizationError;
use super::super::{invariant, time};
use super::ballots::still_joined;
use super::projection::{MotionRow, load_ballots, load_motion, load_roster};
use super::types::{
    BallotChoice, MotionKind, MotionOutcome, MotionPosition, MotionState, MotionVoidReason,
    OrganizationGovernanceRejection as Rejection,
};
use super::{GovernanceContext, rejected};

const CLOSE_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_motions SET state='CLOSED',revision=2,close_request_id=?2,closed_at_ms=?3,outcome=?4,void_reason=?5,yes_count=?6,no_count=?7,abstain_count=?8,absent_count=?9,lockout_until_ms=?10,leadership_revision_after=?11 WHERE motion_id=?1 AND state='OPEN'",
)
.as_str();
const RECALL_LEADER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='RECALLED',basis_ref=?3,updated_at_ms=?4 WHERE organization_id=?1 AND team_id=?2 AND state='ACTIVE' AND leader_participation_id=?5 AND revision=?6",
)
.as_str();
const SEAT_SUCCESSOR_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='ACTIVE',leader_participation_id=?5,revision=revision+1,basis='SUCCESSOR',basis_ref=?3,updated_at_ms=?4 WHERE organization_id=?1 AND team_id=?2 AND state='LEADERLESS' AND basis IN('RECALLED','VACATED') AND revision=?6",
)
.as_str();

/// The closing write of one motion.
struct Closing {
    outcome: MotionOutcome,
    void_reason: Option<MotionVoidReason>,
    tally: Option<ElectionTally>,
    lockout_until_ms: Option<i64>,
    /// The leader the motion removes (recall) or seats (election).
    transition: Option<WorkspaceParticipationId>,
}

impl Closing {
    const fn voided(reason: MotionVoidReason) -> Self {
        Self {
            outcome: MotionOutcome::Voided,
            void_reason: Some(reason),
            tally: None,
            lockout_until_ms: None,
            transition: None,
        }
    }
}

pub(super) fn close_motion(
    context: &GovernanceContext<'_, '_>,
    expected_leadership_revision: u64,
) -> Result<u64, OrganizationError> {
    let motion = load_motion(
        context.tx,
        context.organization_id,
        context.team_id(),
        context.motion_id,
    )?
    .ok_or(rejected(Rejection::MotionNotFound))?;
    if motion.state != MotionState::Open {
        return Err(rejected(Rejection::MotionNotOpen));
    }
    let leadership = context.team.leadership();
    if expected_leadership_revision != leadership.revision() {
        return Err(rejected(Rejection::StaleLeadershipRevision));
    }
    let closing = match moot(context, &motion)? {
        Some(reason) => Closing::voided(reason),
        None if context.now_ms < motion.deadline_at_ms => {
            return Err(rejected(Rejection::MotionDeadlineNotReached));
        }
        None => decide(context, &motion)?,
    };
    let closed_at_ms = context.now_ms.max(motion.opened_at_ms);
    let after = closing
        .transition
        .map(|_| {
            motion
                .leadership_revision_at_open
                .checked_add(1)
                .ok_or(OperationsError::Bounds(
                    "organization team leadership revision",
                ))
                .and_then(signed)
        })
        .transpose()?;
    write_close(context, &closing, closed_at_ms, after)?;
    if let Some(participation_id) = closing.transition {
        let sql = match motion.kind {
            MotionKind::Recall => RECALL_LEADER_SQL,
            MotionKind::SuccessorElection => SEAT_SUCCESSOR_SQL,
        };
        let changed = context.tx.execute(
            sql,
            params![
                context.organization_id.into_uuid().as_bytes(),
                context.team_id().as_bytes(),
                context.motion_id.as_bytes(),
                closed_at_ms,
                participation_id.into_uuid().as_bytes(),
                signed(motion.leadership_revision_at_open)?,
            ],
        )?;
        if changed != 1 {
            return Err(rejected(Rejection::StaleLeadershipRevision));
        }
    }
    Ok(2)
}

/// Contract order: a retired Team, then leadership changed since open,
/// then (election) a nominee who is no longer the JOINED member frozen at
/// open.
fn moot(
    context: &GovernanceContext<'_, '_>,
    motion: &MotionRow,
) -> Result<Option<MotionVoidReason>, OperationsError> {
    if context.team.team().state() != TeamState::Active {
        return Ok(Some(MotionVoidReason::TeamRetired));
    }
    if context.team.leadership().revision() != motion.leadership_revision_at_open {
        return Ok(Some(MotionVoidReason::LeadershipChanged));
    }
    if let Some(nominee) = motion.nominee {
        let frozen = load_roster(context.tx, context.motion_id)?
            .into_iter()
            .find(|entry| entry.position == MotionPosition::Nominee)
            .filter(|entry| entry.participation_id == nominee)
            .ok_or(OperationsError::Corrupt(
                "organization motion nominee outside its roster",
            ))?;
        if !still_joined(context.team, nominee, frozen.joined_at_ms) {
            return Ok(Some(MotionVoidReason::NomineeLeft));
        }
    }
    Ok(None)
}

const fn vote(choice: BallotChoice) -> ElectionVote {
    match choice {
        BallotChoice::Yes => ElectionVote::Yes,
        BallotChoice::No => ElectionVote::No,
        BallotChoice::Abstain => ElectionVote::Abstain,
    }
}

/// Tally the frozen electorate at the close observation and map the policy
/// result onto the motion outcome.
fn decide(
    context: &GovernanceContext<'_, '_>,
    motion: &MotionRow,
) -> Result<Closing, OperationsError> {
    let electorate = load_roster(context.tx, context.motion_id)?
        .into_iter()
        .filter(|entry| entry.eligibility.votes())
        .map(|entry| entry.participation_id.into_uuid().as_u128())
        .collect();
    let ballots = load_ballots(context.tx, context.motion_id)?
        .into_iter()
        .map(|ballot| {
            EffectiveElectionBallot::new(
                ballot.voter_participation_id.into_uuid().as_u128(),
                vote(ballot.choice),
                time(ballot.recorded_at_ms)?,
            )
            .map_err(invariant("organization motion ballot"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let deadline = time(motion.deadline_at_ms)?;
    let tally = tally_election(
        &ElectionTallyInput::new(
            ElectionScope::Team,
            time(motion.opened_at_ms)?,
            electorate,
            ballots,
            deadline,
            time(context.now_ms)?,
        )
        .map_err(invariant("organization motion tally input"))?,
    )
    .map_err(invariant("organization motion tally"))?;
    let unexpected = || OperationsError::Corrupt("organization motion tally status");
    let (outcome, lockout_until_ms, transition) = match motion.kind {
        MotionKind::Recall => match classify_recall_disposition(tally, deadline)
            .map_err(invariant("organization motion recall disposition"))?
        {
            RecallGovernanceDisposition::Approved => {
                (MotionOutcome::Recalled, None, motion.incumbent)
            }
            RecallGovernanceDisposition::Rejected => (MotionOutcome::Retained, None, None),
            RecallGovernanceDisposition::Invalidated { lockout_until_ms } => (
                MotionOutcome::Invalidated,
                Some(
                    i64::try_from(lockout_until_ms)
                        .map_err(|_| OperationsError::Bounds("organization recall lockout"))?,
                ),
                None,
            ),
            RecallGovernanceDisposition::Open
            | RecallGovernanceDisposition::InsufficientElectorate => return Err(unexpected()),
        },
        MotionKind::SuccessorElection => match tally.status() {
            ElectionTallyStatus::Passed => (MotionOutcome::Elected, None, motion.nominee),
            ElectionTallyStatus::Rejected => (MotionOutcome::NotElected, None, None),
            ElectionTallyStatus::NoQuorum => (MotionOutcome::NoQuorum, None, None),
            ElectionTallyStatus::Open | ElectionTallyStatus::InsufficientElectorate => {
                return Err(unexpected());
            }
        },
    };
    if matches!(outcome, MotionOutcome::Recalled | MotionOutcome::Elected) && transition.is_none() {
        return Err(OperationsError::Corrupt("organization motion subject"));
    }
    Ok(Closing {
        outcome,
        void_reason: None,
        tally: Some(tally),
        lockout_until_ms,
        transition,
    })
}

fn write_close(
    context: &GovernanceContext<'_, '_>,
    closing: &Closing,
    closed_at_ms: i64,
    leadership_revision_after: Option<i64>,
) -> Result<(), OperationsError> {
    let count = |value: usize| signed(u64::try_from(value).unwrap_or(u64::MAX));
    let counts = closing
        .tally
        .map(|tally| -> Result<[i64; 4], OperationsError> {
            Ok([
                count(tally.yes_count())?,
                count(tally.no_count())?,
                count(tally.abstain_count())?,
                count(tally.absent_count())?,
            ])
        })
        .transpose()?;
    let changed = context.tx.execute(
        CLOSE_MOTION_SQL,
        params![
            context.motion_id.as_bytes(),
            context.request_id.as_bytes(),
            closed_at_ms,
            closing.outcome.as_str(),
            closing.void_reason.map(MotionVoidReason::as_str),
            counts.map(|counts| counts[0]),
            counts.map(|counts| counts[1]),
            counts.map(|counts| counts[2]),
            counts.map(|counts| counts[3]),
            closing.lockout_until_ms,
            leadership_revision_after,
        ],
    )?;
    if changed != 1 {
        return Err(OperationsError::Corrupt("organization motion close"));
    }
    Ok(())
}
