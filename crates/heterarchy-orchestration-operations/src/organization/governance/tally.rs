//! Closing a motion: the moot rule, the legacy tally of an operator motion
//! at its deadline, and the one closing write with the leadership
//! transition (a revision CAS) in the same transaction as the motion row.
//! Agent-driven recalls are tallied by `recall`, then close through here.

use heterarchy_orchestration_policy::organization_governance::{
    EffectiveElectionBallot, ElectionScope, ElectionTallyInput, ElectionVote,
    RecallGovernanceDisposition, classify_recall_disposition, tally_election,
};

use crate::catalog::signed;
use crate::pg_db::params;
use crate::{OperationsError, TeamState, WorkspaceParticipationId};

use super::super::types::{OrganizationError, OrganizationTeamView};
use super::super::{invariant, time};
use super::projection::{MotionRow, load_ballots, load_roster};
use super::types::{
    BallotChoice, MotionKind, MotionOutcome, MotionTally, MotionVoidReason,
    OrganizationGovernanceRejection as Rejection,
};
use super::{GovernanceContext, rejected};

const CLOSE_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_motions SET state='CLOSED',revision=2,close_request_id=?2,closed_at_ms=?3,outcome=?4,void_reason=?5,yes_count=?6,no_count=?7,abstain_count=?8,absent_count=?9,lockout_until_ms=?10,leadership_revision_after=?11 WHERE motion_id=?1 AND state='OPEN'",
)
.as_str();
/// Remove the ACTIVE leader `?5` at revision `?6` as RECALLED; `?3` names
/// the RECALLED motion or the owner's REPLACE decision.
pub(super) const RECALL_LEADER_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_team_leadership SET state='LEADERLESS',leader_participation_id=NULL,revision=revision+1,basis='RECALLED',basis_ref=?3,updated_at_ms=?4 WHERE organization_id=?1 AND team_id=?2 AND state='ACTIVE' AND leader_participation_id=?5 AND revision=?6",
)
.as_str();

/// The closing write of one motion.
pub(super) struct Closing {
    pub(super) outcome: MotionOutcome,
    pub(super) void_reason: Option<MotionVoidReason>,
    pub(super) tally: Option<MotionTally>,
    pub(super) lockout_until_ms: Option<i64>,
    /// The leader a RECALLED recall removes.
    pub(super) transition: Option<WorkspaceParticipationId>,
}

impl Closing {
    pub(super) const fn voided(reason: MotionVoidReason) -> Self {
        Self {
            outcome: MotionOutcome::Voided,
            void_reason: Some(reason),
            tally: None,
            lockout_until_ms: None,
            transition: None,
        }
    }
}

/// Contract order: a retired Team, then leadership changed since open.
pub(super) fn moot(team: &OrganizationTeamView, motion: &MotionRow) -> Option<MotionVoidReason> {
    if !matches!(team.team().state(), TeamState::Active) {
        return Some(MotionVoidReason::TeamRetired);
    }
    if team.leadership().revision() != motion.leadership_revision_at_open {
        return Some(MotionVoidReason::LeadershipChanged);
    }
    None
}

/// Write the close of `motion` and, for a RECALLED recall, remove its
/// leader in the same transaction. A decided close is stamped no earlier
/// than the motion's stored deadline.
pub(super) fn apply_close(
    context: &GovernanceContext<'_, '_>,
    motion: &MotionRow,
    closing: &Closing,
) -> Result<(), OrganizationError> {
    let floor = if closing.outcome == MotionOutcome::Voided {
        motion.opened_at_ms
    } else {
        motion.deadline_at_ms
    };
    let closed_at_ms = context.now_ms.max(floor);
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
    write_close(context, closing, closed_at_ms, after)?;
    if let Some(participation_id) = closing.transition {
        let changed = context.tx.execute(
            RECALL_LEADER_SQL,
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
    Ok(())
}

const fn vote(choice: BallotChoice) -> ElectionVote {
    match choice {
        BallotChoice::Yes => ElectionVote::Yes,
        BallotChoice::No => ElectionVote::No,
        BallotChoice::Abstain => ElectionVote::Abstain,
    }
}

/// Tally a legacy operator recall at its deadline and map the policy
/// result onto the recall outcome. A legacy election can only be voided as
/// moot.
pub(super) fn decide_legacy(
    context: &GovernanceContext<'_, '_>,
    motion: &MotionRow,
) -> Result<Closing, OperationsError> {
    if motion.kind != MotionKind::Recall {
        return Err(OperationsError::Corrupt(
            "legacy organization election left open",
        ));
    }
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
    let (outcome, lockout_until_ms, transition) = match classify_recall_disposition(tally, deadline)
        .map_err(invariant("organization motion recall disposition"))?
    {
        RecallGovernanceDisposition::Approved => (MotionOutcome::Recalled, None, motion.incumbent),
        RecallGovernanceDisposition::Rejected => (MotionOutcome::Retained, None, None),
        RecallGovernanceDisposition::Invalidated { lockout_until_ms } => (
            MotionOutcome::Invalidated,
            Some(
                i64::try_from(lockout_until_ms)
                    .map_err(|_| OperationsError::Bounds("organization recall lockout"))?,
            ),
            None,
        ),
        RecallGovernanceDisposition::Open | RecallGovernanceDisposition::InsufficientElectorate => {
            return Err(OperationsError::Corrupt("organization motion tally status"));
        }
    };
    if outcome == MotionOutcome::Recalled && transition.is_none() {
        return Err(OperationsError::Corrupt("organization motion subject"));
    }
    let count = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
    Ok(Closing {
        outcome,
        void_reason: None,
        tally: Some(MotionTally {
            yes_count: count(tally.yes_count()),
            no_count: count(tally.no_count()),
            abstain_count: count(tally.abstain_count()),
            absent_count: count(tally.absent_count()),
        }),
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
    let counts = closing
        .tally
        .map(|tally| -> Result<[i64; 4], OperationsError> {
            Ok([
                signed(tally.yes_count)?,
                signed(tally.no_count)?,
                signed(tally.abstain_count)?,
                signed(tally.absent_count)?,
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
