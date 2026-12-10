//! Inputs read in the caller's transaction: the Team's governance state,
//! each JOINED member's work in the counting DECIDED plans of the Team, the
//! input fingerprint of the reopen rule, and the verifier choice.

use heterarchy_orchestration_policy::organization_governance::succession::{
    MAX_OBLIGATION_STARS, SuccessorDisqualification, SuccessorWork, VerifierCandidate,
    VerifierStanding, choose_verifier, qualify_successor,
};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, params};
use crate::{OperationsError, WorkspaceParticipationId};

use super::super::super::invariant;
use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::OrganizationId;
use super::super::orchestrator::verifier_baseline;
use super::super::projection::count;
use super::super::types::MotionParticipant;

const TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT ot.state,l.state,l.basis,l.revision,COALESCE(m.incumbent_participation_id,rv.leader_participation_id),r.orchestrator_participation_id,(SELECT COUNT(*) FROM ops_team_members AS j WHERE j.workspace_id=ot.workspace_id AND j.team_id=ot.team_id AND j.state='JOINED') FROM ops_teams AS ot JOIN ops_org_team_leadership AS l ON l.organization_id=ot.workspace_id AND l.team_id=ot.team_id JOIN ops_org_registry AS r ON r.organization_id=l.organization_id LEFT JOIN ops_org_motions AS m ON l.basis='RECALLED' AND m.motion_id=l.basis_ref LEFT JOIN ops_org_recall_reviews AS rv ON l.basis='RECALLED' AND rv.decision_id=l.basis_ref WHERE ot.workspace_id=?1 AND ot.team_id=?2",
)
.as_str();
const INPUTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT (SELECT COALESCE(SUM(t.revision),0) FROM ops_team_members AS t WHERE t.workspace_id=?1 AND t.team_id=?2),(SELECT COUNT(*) FROM ops_org_mission_dispositions AS d WHERE d.organization_id=?1 AND d.team_id=?2 AND d.kind='DECIDED')",
)
.as_str();
const JOINED_MEMBERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT t.participation_id,p.agent_profile_id,t.joined_at_ms FROM ops_team_members AS t JOIN ops_workspace_participations AS p ON p.workspace_id=t.workspace_id AND p.participation_id=t.participation_id WHERE t.workspace_id=?1 AND t.team_id=?2 AND t.state='JOINED' ORDER BY t.participation_id",
)
.as_str();
/// The member's obligations in DECIDED plans of the Team recorded since it
/// joined; a plan with any obligation above 5 stars is a legacy plan and
/// counts for nobody.
const WORK_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT o.weight,CASE WHEN (SELECT v.verdict FROM ops_org_mission_verdicts AS v WHERE v.plan_id=o.plan_id AND v.revision=o.revision AND v.obligation_id=o.obligation_id ORDER BY v.sequence DESC LIMIT 1)='ACCEPTED' THEN 1 ELSE 0 END FROM ops_org_mission_dispositions AS d JOIN ops_org_mission_obligations AS o ON o.plan_id=d.plan_id AND o.revision=d.plan_revision WHERE d.organization_id=?1 AND d.team_id=?2 AND d.kind='DECIDED' AND d.recorded_at_ms>=?4 AND o.assignee_participation_id=?3 AND NOT EXISTS(SELECT 1 FROM ops_org_mission_obligations AS x WHERE x.plan_id=d.plan_id AND x.revision=d.plan_revision AND x.weight>?5)",
)
.as_str();
/// Selections this verifier passed, opened at or after `?3`, whose seated
/// leader a RECALLED vote or the owner's REPLACE of a recall review
/// removed: one row per fact, by the time it became a fact, then
/// selection.
const MISTAKES_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT x.selection_id,x.team_id,x.leader,p.agent_profile_id,x.opened_at_ms,x.fact,x.fact_id,x.fact_at_ms FROM (SELECT s.selection_id AS selection_id,s.team_id AS team_id,s.selected_participation_id AS leader,s.opened_at_ms AS opened_at_ms,'RECALLED' AS fact,m.motion_id AS fact_id,m.closed_at_ms AS fact_at_ms FROM ops_org_successor_selections AS s JOIN ops_org_motions AS m ON m.organization_id=s.organization_id AND m.team_id=s.team_id AND m.kind='RECALL' AND m.outcome='RECALLED' AND m.incumbent_participation_id=s.selected_participation_id AND m.leadership_revision_at_open=s.leadership_revision_after WHERE s.organization_id=?1 AND s.verifier_participation_id=?2 AND s.outcome='SELECTED' AND s.opened_at_ms>=?3 UNION ALL SELECT s.selection_id AS selection_id,s.team_id AS team_id,s.selected_participation_id AS leader,s.opened_at_ms AS opened_at_ms,'REPLACED' AS fact,d.decision_id AS fact_id,d.closed_at_ms AS fact_at_ms FROM ops_org_successor_selections AS s JOIN ops_org_recall_reviews AS rv ON rv.leader_participation_id=s.selected_participation_id AND rv.leadership_revision=s.leadership_revision_after JOIN ops_org_owner_decisions AS d ON d.decision_id=rv.decision_id AND d.organization_id=s.organization_id AND d.team_id=s.team_id AND d.state='RESOLVED' AND d.resolution='REPLACE' WHERE s.organization_id=?1 AND s.verifier_participation_id=?2 AND s.outcome='SELECTED' AND s.opened_at_ms>=?3) AS x JOIN ops_workspace_participations AS p ON p.workspace_id=?1 AND p.participation_id=x.leader ORDER BY x.fact_at_ms,x.selection_id",
)
.as_str();
const OTHER_LEADERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT l.leader_participation_id,l.team_id,t.joined_at_ms,p.agent_profile_id FROM ops_org_team_leadership AS l JOIN ops_workspace_participations AS p ON p.workspace_id=l.organization_id AND p.participation_id=l.leader_participation_id JOIN ops_teams AS ot ON ot.workspace_id=l.organization_id AND ot.team_id=l.team_id JOIN ops_team_members AS t ON t.workspace_id=l.organization_id AND t.team_id=l.team_id AND t.participation_id=l.leader_participation_id AND t.state='JOINED' WHERE l.organization_id=?1 AND l.team_id!=?2 AND l.state='ACTIVE' AND ot.state='ACTIVE' AND NOT EXISTS(SELECT 1 FROM ops_team_members AS x WHERE x.workspace_id=l.organization_id AND x.team_id=?2 AND x.participation_id=l.leader_participation_id AND x.state='JOINED') ORDER BY l.leader_participation_id,l.team_id",
)
.as_str();
const PARTICIPATION_PROFILE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT agent_profile_id FROM ops_workspace_participations WHERE workspace_id=?1 AND participation_id=?2",
)
.as_str();
/// Profile lifecycle is owned by the Profile catalog in the same schema; a
/// catalog without it (an Operations-only store) knows no retired profile.
const PROFILE_CATALOG_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='agent_profiles'",
)
.as_str();
/// Lifecycle state 3 is RETIRED.
const PROFILE_RETIRED_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM agent_profiles WHERE profile_id=?1 AND lifecycle_state=3",
)
.as_str();

/// The Team's governance state as the successor selection sees it.
pub(super) struct TeamFacts {
    pub(super) active: bool,
    /// LEADERLESS after a recall or a vacancy: a successor is wanted.
    pub(super) successor_wanted: bool,
    pub(super) basis: String,
    pub(super) leadership_revision: u64,
    /// The incumbent of the recall named by a RECALLED row.
    pub(super) excluded: Option<WorkspaceParticipationId>,
    pub(super) orchestrator: WorkspaceParticipationId,
    /// JOINED members now.
    pub(super) joined_members: u64,
}

pub(super) fn team_facts(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Option<TeamFacts>, OperationsError> {
    let label = "organization successor team";
    let row = connection
        .query_row(
            TEAM_SQL,
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    count(row, 3, label),
                    row.get::<_, Option<Vec<u8>>>(4)?,
                    row.get::<_, Vec<u8>>(5)?,
                    count(row, 6, label),
                ))
            },
        )
        .optional()?;
    let Some((team_state, state, basis, revision, excluded, orchestrator, joined_members)) = row
    else {
        return Ok(None);
    };
    let successor_wanted =
        state == "LEADERLESS" && matches!(basis.as_str(), "RECALLED" | "VACATED");
    if basis == "RECALLED" && excluded.is_none() {
        return Err(OperationsError::Corrupt(label));
    }
    Ok(Some(TeamFacts {
        active: team_state == "ACTIVE",
        successor_wanted,
        basis,
        leadership_revision: revision?,
        excluded: excluded.map(decode_participation).transpose()?,
        orchestrator: decode_participation(orchestrator)?,
        joined_members: joined_members?,
    }))
}

/// Fingerprint of the inputs of the reopen rule: any membership change
/// raises the revision sum, any new DECIDED disposition the count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Inputs {
    pub(super) member_revisions: i64,
    pub(super) decided_count: i64,
}

pub(super) fn inputs(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Inputs, OperationsError> {
    let (member_revisions, decided_count) = connection.query_row(
        INPUTS_SQL,
        params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok(Inputs {
        member_revisions,
        decided_count,
    })
}

/// One JOINED member's frozen qualification.
pub(super) struct MemberWork {
    pub(super) member: MotionParticipant,
    pub(super) joined_at_ms: i64,
    pub(super) excluded: bool,
    pub(super) work: SuccessorWork,
    pub(super) qualification: Result<(), SuccessorDisqualification>,
}

pub(in crate::organization::governance) fn work(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    participation_id: WorkspaceParticipationId,
    since_ms: i64,
) -> Result<SuccessorWork, OperationsError> {
    let label = "organization successor work";
    let mut statement = connection.prepare(WORK_SQL)?;
    let rows = statement
        .query_map(
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                participation_id.into_uuid().as_bytes(),
                since_ms,
                signed(MAX_OBLIGATION_STARS)?,
            ],
            |row| Ok((count(row, 0, label), row.get::<_, i64>(1)?)),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let obligations = rows
        .into_iter()
        .map(|(stars, accepted)| Ok((stars?, accepted == 1)))
        .collect::<Result<Vec<_>, OperationsError>>()?;
    SuccessorWork::accumulate(obligations).map_err(invariant(label))
}

/// Every JOINED member with its work and qualification, by participation.
pub(super) fn members(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    excluded: Option<WorkspaceParticipationId>,
) -> Result<Vec<MemberWork>, OperationsError> {
    let mut statement = connection.prepare(JOINED_MEMBERS_SQL)?;
    let joined = statement
        .query_map(
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    joined
        .into_iter()
        .map(|(participation, profile, joined_at_ms)| {
            let participation_id = decode_participation(participation)?;
            let work = work(
                connection,
                organization_id,
                team_id,
                participation_id,
                joined_at_ms,
            )?;
            let is_excluded = excluded == Some(participation_id);
            Ok(MemberWork {
                member: MotionParticipant {
                    participation_id,
                    profile_id: decode_profile(profile)?,
                },
                joined_at_ms,
                excluded: is_excluded,
                work,
                qualification: qualify_successor(work, is_excluded),
            })
        })
        .collect()
}

/// One verifier mistake: a selection the verifier passed whose seated
/// leader was later removed.
pub(in crate::organization::governance) struct Mistake {
    pub(in crate::organization::governance) selection_id: Uuid,
    pub(in crate::organization::governance) team_id: Uuid,
    pub(in crate::organization::governance) leader: MotionParticipant,
    pub(in crate::organization::governance) selection_opened_at_ms: i64,
    /// `RECALLED` or `REPLACED`.
    pub(in crate::organization::governance) fact: String,
    pub(in crate::organization::governance) fact_id: Uuid,
    pub(in crate::organization::governance) fact_at_ms: i64,
}

/// The verifier's mistakes in selections opened at or after
/// `opened_since_ms`, by fact time then selection; a selection counts
/// once.
pub(in crate::organization::governance) fn mistakes(
    connection: &Connection,
    organization_id: OrganizationId,
    participation_id: WorkspaceParticipationId,
    opened_since_ms: i64,
) -> Result<Vec<Mistake>, OperationsError> {
    let mut statement = connection.prepare(MISTAKES_SQL)?;
    let rows = statement
        .query_map(
            params![
                organization_id.into_uuid().as_bytes(),
                participation_id.into_uuid().as_bytes(),
                opened_since_ms
            ],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Vec<u8>>(6)?,
                    row.get::<_, i64>(7)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let mut mistakes: Vec<Mistake> = Vec::with_capacity(rows.len());
    for (selection, team, leader, profile, opened, fact, fact_id, fact_at_ms) in rows {
        let selection_id = decode_uuid(selection)?;
        if mistakes
            .iter()
            .any(|mistake| mistake.selection_id == selection_id)
        {
            continue;
        }
        mistakes.push(Mistake {
            selection_id,
            team_id: decode_uuid(team)?,
            leader: MotionParticipant {
                participation_id: decode_participation(leader)?,
                profile_id: decode_profile(profile)?,
            },
            selection_opened_at_ms: opened,
            fact,
            fact_id: decode_uuid(fact_id)?,
            fact_at_ms,
        });
    }
    Ok(mistakes)
}

fn retired(connection: &Connection, profile_id: AgentProfileId) -> Result<bool, OperationsError> {
    let catalog: i64 = connection.query_row(PROFILE_CATALOG_SQL, params![], |row| row.get(0))?;
    if catalog == 0 {
        return Ok(false);
    }
    let retired: i64 = connection.query_row(
        PROFILE_RETIRED_SQL,
        params![profile_id.into_uuid().as_bytes()],
        |row| row.get(0),
    )?;
    Ok(retired > 0)
}

/// The verifier standing of a participation, counting its mistakes in
/// selections opened at or after `opened_since_ms`.
pub(in crate::organization::governance) fn standing(
    connection: &Connection,
    organization_id: OrganizationId,
    participation_id: WorkspaceParticipationId,
    profile_id: AgentProfileId,
    opened_since_ms: i64,
) -> Result<VerifierStanding, OperationsError> {
    let count = mistakes(
        connection,
        organization_id,
        participation_id,
        opened_since_ms,
    )?
    .len();
    Ok(VerifierStanding {
        participation_id: participation_id.into_uuid().as_u128(),
        mistakes: u64::try_from(count)
            .map_err(|_| OperationsError::Corrupt("organization verifier mistakes"))?,
        retired: retired(connection, profile_id)?,
    })
}

/// The verifier of a new selection of `team_id` through the pure policy
/// choice; `None` when no verifier is available. The Orchestrator's
/// mistakes count only from selections opened at or after its seat's
/// verifier baseline (seat start, the owner's last reinstatement within
/// the seat, or the seat's last retention).
pub(super) fn verifier(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    orchestrator: WorkspaceParticipationId,
) -> Result<Option<WorkspaceParticipationId>, OperationsError> {
    let mut statement = connection.prepare(OTHER_LEADERS_SQL)?;
    let leaders = statement
        .query_map(
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    let mut participations = Vec::with_capacity(leaders.len());
    let mut candidates = Vec::with_capacity(leaders.len());
    for (participation, led_team, joined_at_ms, profile) in leaders {
        let participation_id = decode_participation(participation)?;
        let led_team = decode_uuid(led_team)?;
        candidates.push(VerifierCandidate {
            standing: standing(
                connection,
                organization_id,
                participation_id,
                decode_profile(profile)?,
                i64::MIN,
            )?,
            work: work(
                connection,
                organization_id,
                led_team,
                participation_id,
                joined_at_ms,
            )?,
        });
        participations.push(participation_id);
    }
    let orchestrator_profile = decode_profile(connection.query_row(
        PARTICIPATION_PROFILE_SQL,
        params![
            organization_id.into_uuid().as_bytes(),
            orchestrator.into_uuid().as_bytes()
        ],
        |row| row.get::<_, Vec<u8>>(0),
    )?)?;
    let baseline = verifier_baseline(connection, organization_id)?;
    let chosen = choose_verifier(
        standing(
            connection,
            organization_id,
            orchestrator,
            orchestrator_profile,
            baseline,
        )?,
        &candidates,
    );
    Ok(chosen.map(|id| {
        participations
            .iter()
            .copied()
            .find(|participation| participation.into_uuid().as_u128() == id)
            .unwrap_or(orchestrator)
    }))
}
