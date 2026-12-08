//! Opening a recall or a successor election: applicability, the roster and
//! eligibility frozen at open, and the electorate thresholds, all decided by
//! the pure policy functions.

use heterarchy_orchestration_policy::organization_governance::{
    ElectionScope, ElectionTallyInput, RECALL_DECISION_WINDOW_MS, TeamBallotParticipantPosition,
    TeamBallotStage, TeamVoterEligibility, TeamVoterEligibilityBasis,
    n4_recall_incumbent_may_be_included, tally_election, team_voter_eligibility,
};
use heterarchy_orchestration_policy::performance::PerformanceEvaluation;

use crate::catalog::signed;
use crate::pg_db::{OptionalExtension, params};
use crate::{OperationsError, TeamMemberRecord, WorkspaceParticipationId};

use super::super::mission::{decode_count, decode_uuid, plan_performances};
use super::super::types::{
    OrganizationError, OrganizationTeamLeadershipBasis, OrganizationTeamLeadershipState,
};
use super::super::{invariant, time};
use super::projection::recall_lockout;
use super::types::{
    MotionEligibility, MotionKind, MotionPerformanceSource, MotionPosition,
    OrganizationGovernanceRejection as Rejection,
};
use super::{GovernanceContext, rejected};

const EXISTS_MOTION_ID_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_motions WHERE motion_id=?1)",
)
.as_str();
const EXISTS_OPEN_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_motions WHERE organization_id=?1 AND team_id=?2 AND state='OPEN')",
)
.as_str();
/// The member's most recent FINAL snapshot from a DECIDED disposition of
/// this Team recorded at or after the given membership start.
const LATEST_FINAL_SNAPSHOT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT d.disposition_id,d.mission_id,m.accepted_weight,m.obligation_weight FROM ops_org_mission_disposition_members AS m JOIN ops_org_mission_dispositions AS d ON d.disposition_id=m.disposition_id WHERE d.organization_id=?1 AND d.team_id=?2 AND d.kind='DECIDED' AND m.participation_id=?3 AND m.performance_state='FINAL' AND d.recorded_at_ms>=?4 ORDER BY d.recorded_at_ms DESC, d.disposition_id DESC LIMIT 1",
)
.as_str();
const INSERT_MOTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_motions(motion_id,organization_id,team_id,kind,state,revision,open_request_id,close_request_id,leadership_revision_at_open,leadership_basis_at_open,incumbent_participation_id,nominee_participation_id,registered_member_count,incumbent_included,electorate_count,required_quorum,minimum_yes_votes,opened_at_ms,deadline_at_ms,closed_at_ms,outcome,void_reason,yes_count,no_count,abstain_count,absent_count,lockout_until_ms,leadership_revision_after) VALUES(?1,?2,?3,?4,'OPEN',1,?5,NULL,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)",
)
.as_str();
const INSERT_ROSTER_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_motion_electorate(motion_id,participation_id,organization_id,joined_at_ms,position,eligibility,performance_disposition_id,accepted_weight,obligation_weight) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
)
.as_str();

/// One roster entry as frozen at open.
struct FrozenMember {
    participation_id: WorkspaceParticipationId,
    joined_at_ms: i64,
    position: MotionPosition,
    eligibility: MotionEligibility,
    performance: Option<MotionPerformanceSource>,
}

/// The common gates of both opens, in contract order after the kind's
/// applicability: a fresh motion identity and a current leadership view.
fn require_fresh(
    context: &GovernanceContext<'_, '_>,
    expected_leadership_revision: u64,
) -> Result<(), OrganizationError> {
    let used: bool = context.tx.query_row(
        EXISTS_MOTION_ID_SQL,
        params![context.motion_id.as_bytes()],
        |row| row.get(0),
    )?;
    if used {
        return Err(rejected(Rejection::IdentityConflict));
    }
    if expected_leadership_revision != context.team.leadership().revision() {
        return Err(rejected(Rejection::StaleLeadershipRevision));
    }
    Ok(())
}

fn require_no_open_motion(context: &GovernanceContext<'_, '_>) -> Result<(), OrganizationError> {
    let open: bool = context.tx.query_row(
        EXISTS_OPEN_MOTION_SQL,
        params![
            context.organization_id.into_uuid().as_bytes(),
            context.team_id().as_bytes()
        ],
        |row| row.get(0),
    )?;
    if open {
        return Err(rejected(Rejection::MotionAlreadyOpen));
    }
    Ok(())
}

pub(super) fn open_recall(
    context: &GovernanceContext<'_, '_>,
    expected_leadership_revision: u64,
) -> Result<u64, OrganizationError> {
    require_fresh(context, expected_leadership_revision)?;
    let Some(leader) = context.team.leadership().leader() else {
        return Err(rejected(Rejection::RecallNotApplicable));
    };
    require_no_open_motion(context)?;
    let lockout = recall_lockout(context.tx, context.organization_id, context.team_id())?;
    if lockout.is_some_and(|until| context.now_ms < until) {
        return Err(rejected(Rejection::RecallLockedOut));
    }
    open(context, MotionKind::Recall, leader.participation_id)
}

pub(super) fn open_election(
    context: &GovernanceContext<'_, '_>,
    expected_leadership_revision: u64,
    nominee: WorkspaceParticipationId,
) -> Result<u64, OrganizationError> {
    require_fresh(context, expected_leadership_revision)?;
    let leadership = context.team.leadership();
    if leadership.state() != OrganizationTeamLeadershipState::Leaderless
        || !matches!(
            leadership.basis(),
            OrganizationTeamLeadershipBasis::Recalled | OrganizationTeamLeadershipBasis::Vacated
        )
    {
        return Err(rejected(Rejection::ElectionNotApplicable));
    }
    require_no_open_motion(context)?;
    if !context
        .team
        .members()
        .iter()
        .any(|member| member.participation_id() == nominee)
    {
        return Err(rejected(Rejection::NomineeNotJoined));
    }
    open(context, MotionKind::SuccessorElection, nominee)
}

/// The FINAL snapshot that decides a member's performance path, checked
/// against a recomputation through the slice-2 mapping of its plan.
fn performance_source(
    context: &GovernanceContext<'_, '_>,
    participation_id: WorkspaceParticipationId,
    joined_at_ms: i64,
) -> Result<Option<(MotionPerformanceSource, PerformanceEvaluation)>, OperationsError> {
    let row: Option<(Vec<u8>, Vec<u8>, i64, i64)> = context
        .tx
        .query_row(
            LATEST_FINAL_SNAPSHOT_SQL,
            params![
                context.organization_id.into_uuid().as_bytes(),
                context.team_id().as_bytes(),
                participation_id.into_uuid().as_bytes(),
                joined_at_ms
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((disposition_id, mission_id, accepted, obligation)) = row else {
        return Ok(None);
    };
    let label = "organization motion performance snapshot";
    let source = MotionPerformanceSource {
        disposition_id: decode_uuid(disposition_id)?,
        accepted_weight: decode_count(accepted, label)?,
        obligation_weight: decode_count(obligation, label)?,
    };
    let recomputed = plan_performances(context.tx, decode_uuid(mission_id)?)?
        .get(&participation_id)
        .copied();
    match recomputed {
        Some(PerformanceEvaluation::Final(totals))
            if totals.accepted_weight() == source.accepted_weight
                && totals.obligation_weight() == source.obligation_weight =>
        {
            Ok(Some((source, PerformanceEvaluation::Final(totals))))
        }
        _ => Err(OperationsError::Corrupt(label)),
    }
}

fn freeze(
    context: &GovernanceContext<'_, '_>,
    member: &TeamMemberRecord,
    kind: MotionKind,
    subject: WorkspaceParticipationId,
    opened_at_ms: i64,
) -> Result<FrozenMember, OperationsError> {
    let participation_id = member.participation_id();
    let joined_at_ms = member.joined_at().get();
    let position = match kind {
        _ if participation_id != subject => MotionPosition::Member,
        MotionKind::Recall => MotionPosition::Incumbent,
        MotionKind::SuccessorElection => MotionPosition::Nominee,
    };
    let (stage, ballot_position) = match (kind, position) {
        (MotionKind::Recall, MotionPosition::Incumbent) => (
            TeamBallotStage::Recall,
            TeamBallotParticipantPosition::IncumbentUnderRecall,
        ),
        (MotionKind::Recall, _) => (
            TeamBallotStage::Recall,
            TeamBallotParticipantPosition::Other,
        ),
        (MotionKind::SuccessorElection, _) => (
            TeamBallotStage::SuccessorSelection,
            TeamBallotParticipantPosition::Other,
        ),
    };
    let source = performance_source(context, participation_id, joined_at_ms)?;
    let excluded = position == MotionPosition::Incumbent
        && !n4_recall_incumbent_may_be_included(
            context.team.members().len(),
            stage,
            ballot_position,
        );
    let eligibility = if excluded {
        MotionEligibility::ExcludedIncumbent
    } else {
        let performance = source.map_or(PerformanceEvaluation::NotEvaluable, |(_, final_)| final_);
        match team_voter_eligibility(time(joined_at_ms)?, time(opened_at_ms)?, performance)
            .map_err(invariant("organization motion eligibility"))?
        {
            TeamVoterEligibility::Eligible(TeamVoterEligibilityBasis::Tenure) => {
                MotionEligibility::Tenure
            }
            TeamVoterEligibility::Eligible(TeamVoterEligibilityBasis::FinalizedPerformance) => {
                MotionEligibility::FinalizedPerformance
            }
            TeamVoterEligibility::Ineligible => MotionEligibility::Ineligible,
        }
    };
    Ok(FrozenMember {
        participation_id,
        joined_at_ms,
        position,
        eligibility,
        performance: source.map(|(source, _)| source),
    })
}

/// Freeze the roster, refuse an electorate below two, and record the motion
/// with the thresholds of an empty tally of its frozen electorate.
fn open(
    context: &GovernanceContext<'_, '_>,
    kind: MotionKind,
    subject: WorkspaceParticipationId,
) -> Result<u64, OrganizationError> {
    let members = context.team.members();
    let opened_at_ms = members
        .iter()
        .map(|member| member.joined_at().get())
        .fold(context.now_ms, i64::max);
    let window = i64::try_from(RECALL_DECISION_WINDOW_MS)
        .map_err(|_| OperationsError::Bounds("organization motion window"))?;
    let deadline_at_ms = opened_at_ms
        .checked_add(window)
        .ok_or(OperationsError::Bounds("organization motion deadline"))?;
    let roster = members
        .iter()
        .map(|member| freeze(context, member, kind, subject, opened_at_ms))
        .collect::<Result<Vec<_>, _>>()?;
    let electorate: Vec<u128> = roster
        .iter()
        .filter(|entry| entry.eligibility.votes())
        .map(|entry| entry.participation_id.into_uuid().as_u128())
        .collect();
    if electorate.len() < 2 {
        return Err(rejected(Rejection::ElectorateInsufficient));
    }
    let electorate_count = electorate.len();
    let thresholds = tally_election(
        &ElectionTallyInput::new(
            ElectionScope::Team,
            time(opened_at_ms)?,
            electorate,
            Vec::new(),
            time(deadline_at_ms)?,
            time(opened_at_ms)?,
        )
        .map_err(invariant("organization motion electorate"))?,
    )
    .map_err(invariant("organization motion thresholds"))?;
    let incumbent_included = roster
        .iter()
        .any(|entry| entry.position == MotionPosition::Incumbent && entry.eligibility.votes());
    let leadership = context.team.leadership();
    let (incumbent, nominee) = match kind {
        MotionKind::Recall => (Some(subject), None),
        MotionKind::SuccessorElection => (None, Some(subject)),
    };
    let size = |value: usize| signed(u64::try_from(value).unwrap_or(u64::MAX));
    context.tx.execute(
        INSERT_MOTION_SQL,
        params![
            context.motion_id.as_bytes(),
            context.organization_id.into_uuid().as_bytes(),
            context.team_id().as_bytes(),
            kind.as_str(),
            context.request_id.as_bytes(),
            signed(leadership.revision())?,
            leadership.basis().as_str(),
            incumbent.map(|id| id.into_uuid().into_bytes()),
            nominee.map(|id| id.into_uuid().into_bytes()),
            size(members.len())?,
            i64::from(incumbent_included),
            size(electorate_count)?,
            size(thresholds.required_quorum())?,
            size(thresholds.minimum_yes_votes())?,
            opened_at_ms,
            deadline_at_ms,
        ],
    )?;
    for entry in &roster {
        insert_roster_entry(context, entry)?;
    }
    Ok(1)
}

fn insert_roster_entry(
    context: &GovernanceContext<'_, '_>,
    entry: &FrozenMember,
) -> Result<(), OperationsError> {
    context.tx.execute(
        INSERT_ROSTER_SQL,
        params![
            context.motion_id.as_bytes(),
            entry.participation_id.into_uuid().as_bytes(),
            context.organization_id.into_uuid().as_bytes(),
            entry.joined_at_ms,
            entry.position.as_str(),
            entry.eligibility.as_str(),
            entry
                .performance
                .map(|source| source.disposition_id.into_bytes()),
            entry
                .performance
                .map(|source| signed(source.accepted_weight))
                .transpose()?,
            entry
                .performance
                .map(|source| signed(source.obligation_weight))
                .transpose()?,
        ],
    )?;
    Ok(())
}
