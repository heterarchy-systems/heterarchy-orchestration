//! Opening an agent-driven recall: applicability, the roster and
//! eligibility frozen at open, the unresponsive rule, and the electorate
//! thresholds, all decided by the pure policy functions.

use heterarchy_orchestration_policy::organization_governance::recall::{
    RecordedResponse, recall_deadlines, unresponsive,
};
use heterarchy_orchestration_policy::organization_governance::{
    ElectionScope, ElectionTallyInput, TEAM_VOTER_TENURE_MS, TeamVoterEligibility,
    TeamVoterEligibilityBasis, tally_election, team_voter_eligibility,
};
use heterarchy_orchestration_policy::performance::PerformanceEvaluation;
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, params};
use crate::{OperationsError, TeamMemberRecord, WorkspaceParticipationId};

use super::super::mission::{decode_count, decode_uuid, plan_performances};
use super::super::types::{OrganizationError, OrganizationId};
use super::super::{invariant, time};
use super::projection::recall_lockout;
use super::recall::{RecallExclusionReason, RecallInvalidCode, RecallOrigin};
use super::succession::OwnerDecisionKind;
use super::succession::owner::open_decision_id;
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
const INSERT_PROCEEDINGS_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_proceedings(subject_id,organization_id,scope,motion_id,origin,signal_id,owner_grounds,phase,opinions_deadline_ms,ballots_deadline_ms) VALUES(?1,?2,'TEAM_RECALL',?1,?3,?4,?5,'OPINIONS',?6,?7)",
)
.as_str();
const INSERT_EXCLUSION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_proceeding_exclusions(subject_id,participation_id,organization_id,reason) VALUES(?1,?2,?3,?4)",
)
.as_str();
/// A member's recorded Team-level responses in the Organization, newest
/// first: `TEAM_RECALL` ballot acts and opinions, and Team successor
/// statements whose turn COMPLETED.
const TEAM_RESPONSES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.recorded_at_ms,r.kind,r.invalid_code FROM (SELECT a.recorded_at_ms AS recorded_at_ms,a.kind AS kind,a.invalid_code AS invalid_code FROM ops_org_proceeding_ballot_acts AS a JOIN ops_org_proceedings AS p ON p.subject_id=a.subject_id AND p.scope='TEAM_RECALL' WHERE a.organization_id=?1 AND a.participation_id=?2 UNION ALL SELECT o.recorded_at_ms AS recorded_at_ms,'OPINION' AS kind,NULL AS invalid_code FROM ops_org_proceeding_opinions AS o JOIN ops_org_proceedings AS p ON p.subject_id=o.subject_id AND p.scope='TEAM_RECALL' WHERE o.organization_id=?1 AND o.participation_id=?2 UNION ALL SELECT st.recorded_at_ms AS recorded_at_ms,'STATEMENT' AS kind,NULL AS invalid_code FROM ops_org_successor_statements AS st JOIN ops_org_governance_turns AS g ON g.turn_id=st.turn_id WHERE st.organization_id=?1 AND st.participation_id=?2 AND g.state='COMPLETED') AS r ORDER BY r.recorded_at_ms DESC,r.kind LIMIT 16",
)
.as_str();
/// A leader's recorded Organization-level responses, newest first:
/// `ORCHESTRATOR` ballot acts and opinions, and Orchestrator-selection
/// statements whose turn COMPLETED.
const ORCHESTRATOR_RESPONSES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.recorded_at_ms,r.kind,r.invalid_code FROM (SELECT a.recorded_at_ms AS recorded_at_ms,a.kind AS kind,a.invalid_code AS invalid_code FROM ops_org_proceeding_ballot_acts AS a JOIN ops_org_proceedings AS p ON p.subject_id=a.subject_id AND p.scope='ORCHESTRATOR' WHERE a.organization_id=?1 AND a.participation_id=?2 UNION ALL SELECT o.recorded_at_ms AS recorded_at_ms,'OPINION' AS kind,NULL AS invalid_code FROM ops_org_proceeding_opinions AS o JOIN ops_org_proceedings AS p ON p.subject_id=o.subject_id AND p.scope='ORCHESTRATOR' WHERE o.organization_id=?1 AND o.participation_id=?2 UNION ALL SELECT st.recorded_at_ms AS recorded_at_ms,'STATEMENT' AS kind,NULL AS invalid_code FROM ops_org_orchestrator_statements AS st JOIN ops_org_governance_turns AS g ON g.turn_id=st.turn_id WHERE st.organization_id=?1 AND st.participation_id=?2 AND g.state='COMPLETED') AS r ORDER BY r.recorded_at_ms DESC,r.kind LIMIT 16",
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

/// The first gates of a recall: a fresh motion identity and a current
/// leadership view.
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

/// The owner asks the Team to vote: an agent-driven recall of origin
/// `OWNER_REQUEST`, refused while a recall or a recall review is OPEN.
pub(super) fn open_recall(
    context: &GovernanceContext<'_, '_>,
    expected_leadership_revision: u64,
    grounds: Option<&str>,
) -> Result<u64, OrganizationError> {
    require_fresh(context, expected_leadership_revision)?;
    let Some(leader) = context.team.leadership().leader() else {
        return Err(rejected(Rejection::RecallNotApplicable));
    };
    require_no_open_motion(context)?;
    if open_decision_id(
        context.tx,
        context.organization_id,
        context.team_id(),
        OwnerDecisionKind::RecallReview,
    )?
    .is_some()
    {
        return Err(rejected(Rejection::RecallReviewOpen));
    }
    let lockout = recall_lockout(context.tx, context.organization_id, context.team_id())?;
    if lockout.is_some_and(|until| context.now_ms < until) {
        return Err(rejected(Rejection::RecallLockedOut));
    }
    let electorate = freeze_electorate(context, leader.participation_id)?;
    if electorate.counted < 2 {
        return Err(rejected(Rejection::ElectorateInsufficient));
    }
    insert_recall(
        context,
        &electorate,
        leader.participation_id,
        RecallOpening::Owner(grounds),
    )?;
    Ok(1)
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
    incumbent: WorkspaceParticipationId,
    opened_at_ms: i64,
) -> Result<FrozenMember, OperationsError> {
    let participation_id = member.participation_id();
    let joined_at_ms = member.joined_at().get();
    let position = if participation_id == incumbent {
        MotionPosition::Incumbent
    } else {
        MotionPosition::Member
    };
    let source = performance_source(context, participation_id, joined_at_ms)?;
    // The leader under recall never votes on it, at any Team size.
    let eligibility = if position == MotionPosition::Incumbent {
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

/// The roster frozen at open with the UNRESPONSIVE members marked
/// INELIGIBLE, unless counting them is what reaches two voters.
pub(super) struct Electorate {
    pub(super) opened_at_ms: i64,
    roster: Vec<FrozenMember>,
    pub(super) unresponsive: Vec<WorkspaceParticipationId>,
    /// Voters of the frozen electorate.
    pub(super) counted: usize,
}

impl Electorate {
    /// When the electorate first reaches two voters by tenure alone, if a
    /// not yet tenured member gets it later.
    pub(super) fn reaches_two_at(&self) -> Result<Option<i64>, OperationsError> {
        let tenure = i64::try_from(TEAM_VOTER_TENURE_MS)
            .map_err(|_| OperationsError::Bounds("organization voter tenure"))?;
        let mut later: Vec<i64> = self
            .roster
            .iter()
            .filter(|entry| entry.eligibility == MotionEligibility::Ineligible)
            .filter(|entry| !self.unresponsive.contains(&entry.participation_id))
            .map(|entry| entry.joined_at_ms.saturating_add(tenure))
            .filter(|at| *at > self.opened_at_ms)
            .collect();
        later.sort_unstable();
        Ok(2_usize
            .checked_sub(self.counted)
            .filter(|needed| *needed > 0)
            .and_then(|needed| later.get(needed - 1).copied()))
    }
}

/// Freeze the roster against `incumbent` at the open time, then apply the
/// unresponsive rule to its voters.
pub(super) fn freeze_electorate(
    context: &GovernanceContext<'_, '_>,
    incumbent: WorkspaceParticipationId,
) -> Result<Electorate, OperationsError> {
    let opened_at_ms = context
        .team
        .members()
        .iter()
        .map(|member| member.joined_at().get())
        .fold(context.now_ms, i64::max);
    let mut roster = context
        .team
        .members()
        .iter()
        .map(|member| freeze(context, member, incumbent, opened_at_ms))
        .collect::<Result<Vec<_>, _>>()?;
    let voters = roster
        .iter()
        .filter(|entry| entry.eligibility.votes())
        .count();
    let mut unresponsive = Vec::new();
    for entry in roster.iter().filter(|entry| entry.eligibility.votes()) {
        if member_unresponsive(
            context.tx,
            context.organization_id,
            entry.participation_id,
            StandingScope::Team,
        )? {
            unresponsive.push(entry.participation_id);
        }
    }
    // Counting the unresponsive members is what reaches two: count them.
    if voters - unresponsive.len() < 2 {
        unresponsive.clear();
    }
    for entry in &mut roster {
        if unresponsive.contains(&entry.participation_id) {
            entry.eligibility = MotionEligibility::Ineligible;
        }
    }
    Ok(Electorate {
        opened_at_ms,
        roster,
        counted: voters - unresponsive.len(),
        unresponsive,
    })
}

/// Why an agent-driven recall opens.
#[derive(Clone, Copy)]
pub(super) enum RecallOpening<'a> {
    Signal(Uuid),
    Owner(Option<&'a str>),
}

/// Record an agent-driven recall: the motion (nominal deadline one
/// millisecond after its open; the real deadlines live in the
/// proceedings), its roster, its proceedings in OPINIONS and its
/// exclusions. The electorate must have at least two voters.
pub(super) fn insert_recall(
    context: &GovernanceContext<'_, '_>,
    electorate: &Electorate,
    incumbent: WorkspaceParticipationId,
    opening: RecallOpening<'_>,
) -> Result<(), OrganizationError> {
    let opened_at_ms = electorate.opened_at_ms;
    let roster = &electorate.roster;
    let voters: Vec<u128> = roster
        .iter()
        .filter(|entry| entry.eligibility.votes())
        .map(|entry| entry.participation_id.into_uuid().as_u128())
        .collect();
    if voters.len() < 2 {
        return Err(rejected(Rejection::ElectorateInsufficient));
    }
    let electorate_count = voters.len();
    let (opinions_deadline, ballots_deadline) =
        recall_deadlines(time(opened_at_ms)?).map_err(invariant("organization recall schedule"))?;
    let thresholds = tally_election(
        &ElectionTallyInput::new(
            ElectionScope::Team,
            time(opened_at_ms)?,
            voters,
            Vec::new(),
            ballots_deadline,
            time(opened_at_ms)?,
        )
        .map_err(invariant("organization motion electorate"))?,
    )
    .map_err(invariant("organization motion thresholds"))?;
    let leadership = context.team.leadership();
    let size = |value: usize| signed(u64::try_from(value).unwrap_or(u64::MAX));
    let nominal_deadline = opened_at_ms
        .checked_add(1)
        .ok_or(OperationsError::Bounds("organization motion deadline"))?;
    context.tx.execute(
        INSERT_MOTION_SQL,
        params![
            context.motion_id.as_bytes(),
            context.organization_id.into_uuid().as_bytes(),
            context.team_id().as_bytes(),
            MotionKind::Recall.as_str(),
            context.request_id.as_bytes(),
            signed(leadership.revision())?,
            leadership.basis().as_str(),
            incumbent.into_uuid().as_bytes(),
            None::<[u8; 16]>,
            size(roster.len())?,
            // The incumbent is never an elector of its own recall.
            0_i64,
            size(electorate_count)?,
            size(thresholds.required_quorum())?,
            size(thresholds.minimum_yes_votes())?,
            opened_at_ms,
            nominal_deadline,
        ],
    )?;
    for entry in roster {
        insert_roster_entry(context, entry)?;
    }
    let (origin, signal_id, grounds) = match opening {
        RecallOpening::Signal(signal_id) => (RecallOrigin::Signal, Some(signal_id), None),
        RecallOpening::Owner(grounds) => (RecallOrigin::OwnerRequest, None, grounds.map(str::trim)),
    };
    context.tx.execute(
        INSERT_PROCEEDINGS_SQL,
        params![
            context.motion_id.as_bytes(),
            context.organization_id.into_uuid().as_bytes(),
            origin.as_str(),
            signal_id.map(Uuid::into_bytes),
            grounds,
            signed(opinions_deadline)?,
            signed(ballots_deadline)?,
        ],
    )?;
    for participation_id in &electorate.unresponsive {
        context.tx.execute(
            INSERT_EXCLUSION_SQL,
            params![
                context.motion_id.as_bytes(),
                participation_id.into_uuid().as_bytes(),
                context.organization_id.into_uuid().as_bytes(),
                RecallExclusionReason::Unresponsive.as_str(),
            ],
        )?;
    }
    Ok(())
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

/// The scope whose responses an unresponsive standing reads: acts of one
/// scope never count in the other.
#[derive(Clone, Copy)]
pub(in crate::organization::governance) enum StandingScope {
    /// Team recalls and Team successor selections.
    Team,
    /// Orchestrator votes and Orchestrator selections.
    Organization,
}

/// The unresponsive rule over the member's recorded responses in one scope.
pub(in crate::organization::governance) fn member_unresponsive(
    connection: &Connection,
    organization_id: OrganizationId,
    participation_id: WorkspaceParticipationId,
    scope: StandingScope,
) -> Result<bool, OperationsError> {
    let sql = match scope {
        StandingScope::Team => TEAM_RESPONSES_SQL,
        StandingScope::Organization => ORCHESTRATOR_RESPONSES_SQL,
    };
    let mut statement = connection.prepare(sql)?;
    let rows = statement
        .query_map(
            params![
                organization_id.into_uuid().as_bytes(),
                participation_id.into_uuid().as_bytes()
            ],
            |row| Ok((row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let responses = rows
        .into_iter()
        .map(|(kind, code)| match (kind.as_str(), code) {
            ("INVALID", Some(code)) => Ok(RecordedResponse::InvalidBallot {
                strike: RecallInvalidCode::decode(&code)?.strikes(),
            }),
            ("INVALID", None) => Err(OperationsError::Corrupt("organization recall ballot act")),
            _ => Ok(RecordedResponse::Answered),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(unresponsive(responses))
}
