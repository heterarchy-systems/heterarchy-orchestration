//! Motion rows and their read models. Every value comes from one read in
//! the caller's transaction.

use uuid::Uuid;

use crate::pg_db::{Connection, OptionalExtension, Row, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::mission::{decode_count, decode_participation, decode_profile, decode_uuid};
use super::super::types::{OrganizationId, OrganizationTeamLeadership};
use super::recall::projection as recall;
use super::succession::projection::{motion_turns, open_owner_decision, selection_summaries};
use super::succession::{OwnerDecisionKind, successor_standing};
use super::types::{
    BallotChoice, MAX_MOTIONS_PER_READ, MotionBallotView, MotionEligibility, MotionKind,
    MotionOutcome, MotionParticipant, MotionPerformanceSource, MotionPosition, MotionRosterEntry,
    MotionState, MotionTally, MotionVoidReason, OrganizationMotionSummary, OrganizationMotionView,
    OrganizationTeamGovernance,
};

const SELECT_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT kind,state,revision,leadership_revision_at_open,leadership_revision_after,incumbent_participation_id,nominee_participation_id,registered_member_count,incumbent_included,electorate_count,required_quorum,minimum_yes_votes,opened_at_ms,deadline_at_ms,closed_at_ms,outcome,void_reason,yes_count,no_count,abstain_count,absent_count,lockout_until_ms FROM ops_org_motions WHERE motion_id=?1 AND organization_id=?2 AND team_id=?3",
)
.as_str();
const SELECT_ROSTER_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT e.participation_id,p.agent_profile_id,e.joined_at_ms,CASE WHEN t.state='JOINED' AND t.joined_at_ms=e.joined_at_ms THEN 1 ELSE 0 END,e.position,e.eligibility,e.performance_disposition_id,e.accepted_weight,e.obligation_weight FROM ops_org_motion_electorate AS e JOIN ops_org_motions AS mo ON mo.motion_id=e.motion_id LEFT JOIN ops_workspace_participations AS p ON p.workspace_id=e.organization_id AND p.participation_id=e.participation_id LEFT JOIN ops_team_members AS t ON t.workspace_id=mo.organization_id AND t.team_id=mo.team_id AND t.participation_id=e.participation_id WHERE e.motion_id=?1 ORDER BY e.participation_id",
)
.as_str();
const SELECT_BALLOTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT b.voter_participation_id,p.agent_profile_id,b.sequence,b.choice,b.recorded_at_ms FROM ops_org_motion_ballots AS b JOIN ops_org_motions AS mo ON mo.motion_id=b.motion_id LEFT JOIN ops_workspace_participations AS p ON p.workspace_id=mo.organization_id AND p.participation_id=b.voter_participation_id WHERE b.motion_id=?1 ORDER BY b.sequence",
)
.as_str();
const LIST_MOTIONS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.motion_id,m.kind,m.state,m.outcome,COALESCE(p.void_cause,m.void_reason),m.opened_at_ms,COALESCE(p.ballots_deadline_ms,m.deadline_at_ms),m.closed_at_ms,m.lockout_until_ms FROM ops_org_motions AS m LEFT JOIN ops_org_proceedings AS p ON p.motion_id=m.motion_id WHERE m.organization_id=?1 AND m.team_id=?2 ORDER BY m.opened_at_ms DESC, m.motion_id DESC LIMIT ?3",
)
.as_str();
const SELECT_OPEN_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT m.motion_id,m.kind,m.state,m.outcome,COALESCE(p.void_cause,m.void_reason),m.opened_at_ms,COALESCE(p.ballots_deadline_ms,m.deadline_at_ms),m.closed_at_ms,m.lockout_until_ms FROM ops_org_motions AS m LEFT JOIN ops_org_proceedings AS p ON p.motion_id=m.motion_id WHERE m.organization_id=?1 AND m.team_id=?2 AND m.state='OPEN'",
)
.as_str();
const RECALL_LOCKOUT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT MAX(lockout_until_ms) FROM ops_org_motions WHERE organization_id=?1 AND team_id=?2 AND kind='RECALL' AND outcome='INVALIDATED'",
)
.as_str();

/// One stored motion header of a known Team.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MotionRow {
    pub(super) kind: MotionKind,
    pub(super) state: MotionState,
    pub(super) revision: u64,
    pub(super) leadership_revision_at_open: u64,
    pub(super) leadership_revision_after: Option<u64>,
    pub(super) incumbent: Option<WorkspaceParticipationId>,
    pub(super) nominee: Option<WorkspaceParticipationId>,
    pub(super) registered_member_count: u64,
    pub(super) incumbent_included: bool,
    pub(super) electorate_count: u64,
    pub(super) required_quorum: u64,
    pub(super) minimum_yes_votes: u64,
    pub(super) opened_at_ms: i64,
    pub(super) deadline_at_ms: i64,
    pub(super) closed_at_ms: Option<i64>,
    pub(super) outcome: Option<MotionOutcome>,
    pub(super) void_reason: Option<MotionVoidReason>,
    pub(super) tally: Option<MotionTally>,
    pub(super) lockout_until_ms: Option<i64>,
}

pub(super) fn count(
    row: &Row<'_>,
    index: usize,
    label: &'static str,
) -> Result<u64, OperationsError> {
    decode_count(row.get(index)?, label)
}

pub(super) fn optional_count(
    row: &Row<'_>,
    index: usize,
    label: &'static str,
) -> Result<Option<u64>, OperationsError> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| decode_count(value, label))
        .transpose()
}

pub(super) fn optional_participation(
    raw: Option<Vec<u8>>,
) -> Result<Option<WorkspaceParticipationId>, OperationsError> {
    raw.map(decode_participation).transpose()
}

pub(super) fn flag(value: i64, label: &'static str) -> Result<bool, OperationsError> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(OperationsError::Corrupt(label)),
    }
}

fn tally_of(row: &Row<'_>) -> Result<Option<MotionTally>, OperationsError> {
    let label = "organization motion tally";
    let counts = [
        optional_count(row, 17, label)?,
        optional_count(row, 18, label)?,
        optional_count(row, 19, label)?,
        optional_count(row, 20, label)?,
    ];
    Ok(match counts {
        [
            Some(yes_count),
            Some(no_count),
            Some(abstain_count),
            Some(absent_count),
        ] => Some(MotionTally {
            yes_count,
            no_count,
            abstain_count,
            absent_count,
        }),
        [None, None, None, None] => None,
        _ => return Err(OperationsError::Corrupt(label)),
    })
}

fn decode_motion(row: &Row<'_>) -> Result<MotionRow, OperationsError> {
    let label = "organization motion";
    Ok(MotionRow {
        kind: MotionKind::decode(&row.get::<_, String>(0)?)?,
        state: MotionState::decode(&row.get::<_, String>(1)?)?,
        revision: count(row, 2, label)?,
        leadership_revision_at_open: count(row, 3, label)?,
        leadership_revision_after: optional_count(row, 4, label)?,
        incumbent: optional_participation(row.get(5)?)?,
        nominee: optional_participation(row.get(6)?)?,
        registered_member_count: count(row, 7, label)?,
        incumbent_included: flag(row.get(8)?, label)?,
        electorate_count: count(row, 9, label)?,
        required_quorum: count(row, 10, label)?,
        minimum_yes_votes: count(row, 11, label)?,
        opened_at_ms: row.get(12)?,
        deadline_at_ms: row.get(13)?,
        closed_at_ms: row.get(14)?,
        outcome: row
            .get::<_, Option<String>>(15)?
            .as_deref()
            .map(MotionOutcome::decode)
            .transpose()?,
        void_reason: row
            .get::<_, Option<String>>(16)?
            .as_deref()
            .map(MotionVoidReason::decode)
            .transpose()?,
        tally: tally_of(row)?,
        lockout_until_ms: row.get(21)?,
    })
}

pub(super) fn load_motion(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    motion_id: Uuid,
) -> Result<Option<MotionRow>, OperationsError> {
    let row = connection
        .query_row(
            SELECT_MOTION_SQL,
            params![
                motion_id.as_bytes(),
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes()
            ],
            |row| Ok(decode_motion(row)),
        )
        .optional()?;
    row.transpose()
}

fn decode_roster_entry(row: &Row<'_>) -> Result<MotionRosterEntry, OperationsError> {
    let label = "organization motion roster";
    let disposition: Option<Vec<u8>> = row.get(6)?;
    let accepted = optional_count(row, 7, label)?;
    let obligation = optional_count(row, 8, label)?;
    let performance = match (disposition, accepted, obligation) {
        (Some(disposition), Some(accepted_weight), Some(obligation_weight)) => {
            Some(MotionPerformanceSource {
                disposition_id: decode_uuid(disposition)?,
                accepted_weight,
                obligation_weight,
            })
        }
        (None, None, None) => None,
        _ => return Err(OperationsError::Corrupt(label)),
    };
    Ok(MotionRosterEntry {
        participation_id: decode_participation(row.get(0)?)?,
        profile_id: decode_profile(
            row.get::<_, Option<Vec<u8>>>(1)?
                .ok_or(OperationsError::Corrupt(label))?,
        )?,
        joined_at_ms: row.get(2)?,
        joined: flag(row.get(3)?, label)?,
        position: MotionPosition::decode(&row.get::<_, String>(4)?)?,
        eligibility: MotionEligibility::decode(&row.get::<_, String>(5)?)?,
        performance,
    })
}

/// The roster frozen at open, ordered by participation.
pub(super) fn load_roster(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<Vec<MotionRosterEntry>, OperationsError> {
    let mut statement = connection.prepare(SELECT_ROSTER_SQL)?;
    let rows = statement
        .query_map(params![motion_id.as_bytes()], |row| {
            Ok(decode_roster_entry(row))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().collect()
}

fn decode_ballot(row: &Row<'_>) -> Result<MotionBallotView, OperationsError> {
    let label = "organization motion ballot";
    Ok(MotionBallotView {
        voter_participation_id: decode_participation(row.get(0)?)?,
        voter_profile_id: decode_profile(
            row.get::<_, Option<Vec<u8>>>(1)?
                .ok_or(OperationsError::Corrupt(label))?,
        )?,
        sequence: count(row, 2, label)?,
        choice: BallotChoice::decode(&row.get::<_, String>(3)?)?,
        recorded_at_ms: row.get(4)?,
    })
}

/// Every ballot of a motion, in sequence order.
pub(super) fn load_ballots(
    connection: &Connection,
    motion_id: Uuid,
) -> Result<Vec<MotionBallotView>, OperationsError> {
    let mut statement = connection.prepare(SELECT_BALLOTS_SQL)?;
    let rows = statement
        .query_map(params![motion_id.as_bytes()], |row| Ok(decode_ballot(row)))?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter().collect()
}

fn participant(
    roster: &[MotionRosterEntry],
    participation_id: Option<WorkspaceParticipationId>,
) -> Result<Option<MotionParticipant>, OperationsError> {
    participation_id
        .map(|participation_id| {
            roster
                .iter()
                .find(|entry| entry.participation_id == participation_id)
                .map(|entry| MotionParticipant {
                    participation_id,
                    profile_id: entry.profile_id,
                })
                .ok_or(OperationsError::Corrupt(
                    "organization motion subject outside its roster",
                ))
        })
        .transpose()
}

pub(super) fn motion_view(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    motion_id: Uuid,
) -> Result<Option<OrganizationMotionView>, OperationsError> {
    let Some(motion) = load_motion(connection, organization_id, team_id, motion_id)? else {
        return Ok(None);
    };
    let roster = load_roster(connection, motion_id)?;
    let ballots = load_ballots(connection, motion_id)?;
    let proceedings = recall::proceedings(connection, motion_id)?;
    let ballot_acts = recall::ballot_acts(connection, motion_id)?;
    let invalid_count = u64::try_from(
        ballot_acts
            .iter()
            .filter(|act| act.kind == super::recall::RecallActKind::Invalid)
            .count(),
    )
    .map_err(|_| OperationsError::Bounds("organization recall acts"))?;
    let void_reason = match &proceedings {
        Some(proceedings) if proceedings.void_cause.is_some() => Some(MotionVoidReason::NotRun),
        _ => motion.void_reason,
    };
    Ok(Some(OrganizationMotionView {
        motion_id,
        organization_id,
        team_id,
        kind: motion.kind,
        state: motion.state,
        revision: motion.revision,
        leadership_revision_at_open: motion.leadership_revision_at_open,
        leadership_revision_after: motion.leadership_revision_after,
        incumbent: participant(&roster, motion.incumbent)?,
        nominee: participant(&roster, motion.nominee)?,
        registered_member_count: motion.registered_member_count,
        incumbent_included: motion.incumbent_included,
        electorate_count: motion.electorate_count,
        required_quorum: motion.required_quorum,
        minimum_yes_votes: motion.minimum_yes_votes,
        opened_at_ms: motion.opened_at_ms,
        // An agent-driven recall shows its real deadline, never the
        // nominal one its row stores.
        deadline_at_ms: proceedings
            .as_ref()
            .map_or(motion.deadline_at_ms, |proceedings| {
                proceedings.ballots_deadline_ms
            }),
        closed_at_ms: motion.closed_at_ms,
        outcome: motion.outcome,
        void_reason,
        lockout_until_ms: motion.lockout_until_ms,
        tally: motion.tally,
        opinions: recall::opinions(connection, motion_id)?,
        exclusions: recall::exclusions(connection, motion_id)?,
        turns: motion_turns(connection, motion_id)?,
        roster,
        ballots,
        proceedings,
        ballot_acts,
        invalid_count,
    }))
}

fn decode_summary(row: &Row<'_>) -> Result<OrganizationMotionSummary, OperationsError> {
    Ok(OrganizationMotionSummary {
        motion_id: decode_uuid(row.get(0)?)?,
        kind: MotionKind::decode(&row.get::<_, String>(1)?)?,
        state: MotionState::decode(&row.get::<_, String>(2)?)?,
        outcome: row
            .get::<_, Option<String>>(3)?
            .as_deref()
            .map(MotionOutcome::decode)
            .transpose()?,
        void_reason: row
            .get::<_, Option<String>>(4)?
            .as_deref()
            .map(MotionVoidReason::decode)
            .transpose()?,
        opened_at_ms: row.get(5)?,
        deadline_at_ms: row.get(6)?,
        closed_at_ms: row.get(7)?,
        lockout_until_ms: row.get(8)?,
    })
}

/// The latest recall lockout ever set on a Team, in force or not.
pub(super) fn recall_lockout(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Option<i64>, OperationsError> {
    Ok(connection.query_row(
        RECALL_LOCKOUT_SQL,
        params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
        |row| row.get(0),
    )?)
}

pub(super) fn team_governance(
    connection: &Connection,
    organization_id: OrganizationId,
    leadership: OrganizationTeamLeadership,
    team_id: Uuid,
    now_ms: i64,
) -> Result<OrganizationTeamGovernance, OperationsError> {
    let organization = organization_id.into_uuid();
    let open_motion = connection
        .query_row(
            SELECT_OPEN_MOTION_SQL,
            params![organization.as_bytes(), team_id.as_bytes()],
            |row| Ok(decode_summary(row)),
        )
        .optional()?
        .transpose()?;
    let limit = i64::try_from(MAX_MOTIONS_PER_READ)
        .map_err(|_| OperationsError::Bounds("organization motion read"))?;
    let mut statement = connection.prepare(LIST_MOTIONS_SQL)?;
    let motions = statement
        .query_map(
            params![organization.as_bytes(), team_id.as_bytes(), limit],
            |row| Ok(decode_summary(row)),
        )?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let recall_locked_until_ms =
        recall_lockout(connection, organization_id, team_id)?.filter(|until| *until > now_ms);
    let (open_selection, selections) = selection_summaries(connection, organization_id, team_id)?;
    let (successor_standing, successor_waiting) =
        successor_standing(connection, organization_id, team_id, now_ms)?;
    // Any OPEN decision is shown; one whose condition no longer holds is
    // superseded on the next driver step and refused to the owner until
    // then.
    let owner_decision = open_owner_decision(connection, organization_id, team_id)?;
    // A RECALL_REVIEW decision and its review row are written together;
    // one without the other is a corrupt store, never an absent review.
    let owner_review = match owner_decision {
        Some(decision) if decision.kind == OwnerDecisionKind::RecallReview => Some(
            recall::review(connection, decision.decision_id)?.ok_or(OperationsError::Corrupt(
                "organization recall review: OPEN RECALL_REVIEW decision without its review",
            ))?,
        ),
        _ => None,
    };
    let pending_signals = recall::pending_signals(connection, organization_id, team_id)?;
    Ok(OrganizationTeamGovernance {
        team_id,
        leadership,
        open_motion,
        recall_locked_until_ms,
        motions,
        open_selection,
        selections,
        owner_decision,
        owner_review,
        pending_signals,
        successor_standing,
        successor_waiting,
    })
}
