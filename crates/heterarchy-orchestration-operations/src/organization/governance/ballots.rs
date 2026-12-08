//! Immutable ballots of the frozen electorate, inside the decision window.

use crate::catalog::signed;
use crate::pg_db::{OptionalExtension, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::mission::decode_count;
use super::super::types::{OrganizationError, OrganizationTeamView};
use super::projection::load_motion;
use super::types::{
    BallotChoice, MotionEligibility, MotionState, OrganizationGovernanceRejection as Rejection,
};
use super::{GovernanceContext, rejected};

const SELECT_ROSTER_ENTRY_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT eligibility,joined_at_ms FROM ops_org_motion_electorate WHERE motion_id=?1 AND participation_id=?2",
)
.as_str();
const EXISTS_BALLOT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_motion_ballots WHERE motion_id=?1 AND voter_participation_id=?2)",
)
.as_str();
const BALLOT_SEQUENCE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COALESCE(MAX(sequence),0) FROM ops_org_motion_ballots WHERE motion_id=?1",
)
.as_str();
const INSERT_BALLOT_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_motion_ballots(motion_id,voter_participation_id,request_id,sequence,choice,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6)",
)
.as_str();

/// Whether `participation_id` is still the JOINED membership that started
/// at `joined_at_ms`; a member who left, even one who rejoined since, is
/// not.
pub(super) fn still_joined(
    team: &OrganizationTeamView,
    participation_id: WorkspaceParticipationId,
    joined_at_ms: i64,
) -> bool {
    team.members().iter().any(|member| {
        member.participation_id() == participation_id && member.joined_at().get() == joined_at_ms
    })
}

pub(super) fn record_ballot(
    context: &GovernanceContext<'_, '_>,
    voter: WorkspaceParticipationId,
    choice: BallotChoice,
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
    if context.now_ms >= motion.deadline_at_ms {
        return Err(rejected(Rejection::MotionDeadlinePassed));
    }
    let entry: Option<(String, i64)> = context
        .tx
        .query_row(
            SELECT_ROSTER_ENTRY_SQL,
            params![context.motion_id.as_bytes(), voter.into_uuid().as_bytes()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((eligibility, joined_at_ms)) = entry else {
        return Err(rejected(Rejection::VoterNotInElectorate));
    };
    if !MotionEligibility::decode(&eligibility)?.votes() {
        return Err(rejected(Rejection::VoterNotInElectorate));
    }
    if !still_joined(context.team, voter, joined_at_ms) {
        return Err(rejected(Rejection::VoterNotJoined));
    }
    let recorded: bool = context.tx.query_row(
        EXISTS_BALLOT_SQL,
        params![context.motion_id.as_bytes(), voter.into_uuid().as_bytes()],
        |row| row.get(0),
    )?;
    if recorded {
        return Err(rejected(Rejection::BallotAlreadyRecorded));
    }
    let current: i64 = context.tx.query_row(
        BALLOT_SEQUENCE_SQL,
        params![context.motion_id.as_bytes()],
        |row| row.get(0),
    )?;
    let sequence = decode_count(current, "organization motion ballot sequence")?
        .checked_add(1)
        .ok_or(OperationsError::Bounds(
            "organization motion ballot sequence",
        ))?;
    context.tx.execute(
        INSERT_BALLOT_SQL,
        params![
            context.motion_id.as_bytes(),
            voter.into_uuid().as_bytes(),
            context.request_id.as_bytes(),
            signed(sequence)?,
            choice.as_str(),
            context.now_ms.max(motion.opened_at_ms),
        ],
    )?;
    Ok(sequence)
}
