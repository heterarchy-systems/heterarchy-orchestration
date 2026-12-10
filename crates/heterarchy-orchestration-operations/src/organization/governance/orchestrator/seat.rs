//! The current seat and the facts every Organization-level step reads: the
//! seat (derived from the registry and the last ended seat), its latest
//! retention, its verifier baseline and mistakes, the PENDING replacement,
//! and the ACTIVE leaders with their Organization-level standing.

use heterarchy_orchestration_policy::organization_governance::succession::{
    SuccessorDisqualification, SuccessorWork, qualify_successor,
};
use uuid::Uuid;

use crate::OperationsError;
use crate::catalog::signed;
use crate::pg_db::{Connection, OptionalExtension, params};

use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::{OrganizationError, OrganizationId};
use super::super::motions::{StandingScope, member_unresponsive};
use super::super::projection::count;
use super::super::succession::owner::reinstated_at;
use super::super::succession::work::{Mistake, mistakes, work};
use super::super::types::MotionParticipant;
use super::types::{ElectorStanding, MemberEligibility, RetentionSource, RetentionView};

const LABEL: &str = "organization orchestrator seat";

/// The registry's seat; it began at creation or when the last ended seat
/// ended.
const SEAT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT r.orchestrator_participation_id,p.agent_profile_id,r.revision,COALESCE((SELECT MAX(s.ended_at_ms) FROM ops_org_orchestrator_seats AS s WHERE s.organization_id=r.organization_id),r.created_at_ms) FROM ops_org_registry AS r JOIN ops_workspace_participations AS p ON p.workspace_id=r.organization_id AND p.participation_id=r.orchestrator_participation_id WHERE r.organization_id=?1",
)
.as_str();
/// The seat's latest counting retention: a SIGNAL vote closed RETAINED,
/// an owner KEEP whose cause is not `TOO_FEW_LEADERS`, or a `KEEP_CURRENT`.
const RETENTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT x.source,x.id,x.at_ms FROM (SELECT 'SIGNAL_VOTE' AS source,m.motion_id AS id,m.closed_at_ms AS at_ms FROM ops_org_orchestrator_motions AS m JOIN ops_org_proceedings AS p ON p.subject_id=m.motion_id WHERE m.organization_id=?1 AND m.seat_revision=?2 AND m.outcome='RETAINED' AND p.origin='SIGNAL' UNION ALL SELECT CASE WHEN d.resolution='KEEP' THEN 'OWNER_KEEP' ELSE 'OWNER_KEEP_CURRENT' END AS source,d.decision_id AS id,d.closed_at_ms AS at_ms FROM ops_org_orchestrator_decisions AS d WHERE d.organization_id=?1 AND d.seat_revision=?2 AND d.state='RESOLVED' AND ((d.resolution='KEEP' AND d.cause!='TOO_FEW_LEADERS') OR d.resolution='KEEP_CURRENT')) AS x ORDER BY x.at_ms DESC,x.source DESC LIMIT 1",
)
.as_str();
const PENDING_REPLACEMENT_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT replacement_id,seat_revision FROM ops_org_orchestrator_replacements WHERE organization_id=?1 AND state='PENDING'",
)
.as_str();
/// The ACTIVE leaders of ACTIVE Teams, JOINED in the Team they lead, in
/// Team order, with whether a recall or a recall review is OPEN in it.
const LEADERS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT l.team_id,ot.name,l.leader_participation_id,p.agent_profile_id,l.revision,t.joined_at_ms,CASE WHEN EXISTS(SELECT 1 FROM ops_org_motions AS m WHERE m.organization_id=l.organization_id AND m.team_id=l.team_id AND m.kind='RECALL' AND m.state='OPEN') THEN 1 ELSE 0 END,CASE WHEN EXISTS(SELECT 1 FROM ops_org_owner_decisions AS d WHERE d.organization_id=l.organization_id AND d.team_id=l.team_id AND d.kind='RECALL_REVIEW' AND d.state='OPEN') THEN 1 ELSE 0 END FROM ops_org_team_leadership AS l JOIN ops_teams AS ot ON ot.workspace_id=l.organization_id AND ot.team_id=l.team_id JOIN ops_workspace_participations AS p ON p.workspace_id=l.organization_id AND p.participation_id=l.leader_participation_id JOIN ops_team_members AS t ON t.workspace_id=l.organization_id AND t.team_id=l.team_id AND t.participation_id=l.leader_participation_id AND t.state='JOINED' WHERE l.organization_id=?1 AND l.state='ACTIVE' AND ot.state='ACTIVE' ORDER BY ot.created_at_ms,l.team_id",
)
.as_str();
/// Whether a participation is still the ACTIVE leader of the Team at the
/// revision and a JOINED member of it (and of no other Team), with no
/// recall or recall review OPEN in that Team.
const VALID_OPTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT 1 FROM ops_org_team_leadership AS l JOIN ops_teams AS ot ON ot.workspace_id=l.organization_id AND ot.team_id=l.team_id JOIN ops_team_members AS tm ON tm.workspace_id=l.organization_id AND tm.team_id=l.team_id AND tm.participation_id=l.leader_participation_id AND tm.state='JOINED' WHERE l.organization_id=?1 AND l.team_id=?2 AND l.state='ACTIVE' AND l.revision=?3 AND l.leader_participation_id=?4 AND ot.state='ACTIVE' AND NOT EXISTS(SELECT 1 FROM ops_org_motions AS m WHERE m.organization_id=l.organization_id AND m.team_id=l.team_id AND m.kind='RECALL' AND m.state='OPEN') AND NOT EXISTS(SELECT 1 FROM ops_org_owner_decisions AS d WHERE d.organization_id=l.organization_id AND d.team_id=l.team_id AND d.kind='RECALL_REVIEW' AND d.state='OPEN') AND NOT EXISTS(SELECT 1 FROM ops_team_members AS x WHERE x.workspace_id=l.organization_id AND x.participation_id=l.leader_participation_id AND x.state='JOINED' AND x.team_id!=l.team_id)",
)
.as_str();
const TEAM_NAME_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT name FROM ops_teams WHERE workspace_id=?1 AND team_id=?2",
)
.as_str();

/// The current seat.
#[derive(Debug, Clone, Copy)]
pub(super) struct Seat {
    pub(super) organization_id: OrganizationId,
    pub(super) actor: MotionParticipant,
    pub(super) revision: u64,
    pub(super) seated_at_ms: i64,
}

pub(super) fn current(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Seat, OrganizationError> {
    let row = connection
        .query_row(
            SEAT_SQL,
            params![organization_id.into_uuid().as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    count(row, 2, LABEL),
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((participation, profile, revision, seated_at_ms)) = row else {
        return Err(OrganizationError::OrganizationNotFound);
    };
    Ok(Seat {
        organization_id,
        actor: MotionParticipant {
            participation_id: decode_participation(participation)?,
            profile_id: decode_profile(profile)?,
        },
        revision: revision?,
        seated_at_ms,
    })
}

/// The seat's latest counting retention.
pub(super) fn retention(
    connection: &Connection,
    seat: &Seat,
) -> Result<Option<RetentionView>, OperationsError> {
    let row = connection
        .query_row(
            RETENTION_SQL,
            params![
                seat.organization_id.into_uuid().as_bytes(),
                signed(seat.revision)?
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    row.map(|(source, id, at_ms)| {
        Ok(RetentionView {
            source: RetentionSource::decode(&source)?,
            id: decode_uuid(id)?,
            at_ms,
        })
    })
    .transpose()
}

/// The seat's verifier baseline: its start, the owner's last
/// reinstatement within it, or its last retention, whichever is latest.
pub(super) fn baseline(connection: &Connection, seat: &Seat) -> Result<i64, OperationsError> {
    let reinstated = reinstated_at(connection, seat.organization_id, seat.seated_at_ms)?;
    let retained = retention(connection, seat)?.map(|retention| retention.at_ms);
    Ok([Some(seat.seated_at_ms), reinstated, retained]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(seat.seated_at_ms))
}

/// The seat holder's verifier mistakes since the baseline.
pub(super) fn seat_mistakes(
    connection: &Connection,
    seat: &Seat,
    baseline_ms: i64,
) -> Result<Vec<Mistake>, OperationsError> {
    mistakes(
        connection,
        seat.organization_id,
        seat.actor.participation_id,
        baseline_ms,
    )
}

/// The PENDING replacement of the Organization and its seat revision.
pub(super) fn pending_replacement(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Option<(Uuid, u64)>, OperationsError> {
    let row = connection
        .query_row(
            PENDING_REPLACEMENT_SQL,
            params![organization_id.into_uuid().as_bytes()],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, count(row, 1, LABEL))),
        )
        .optional()?;
    row.map(|(id, revision)| Ok((decode_uuid(id)?, revision?)))
        .transpose()
}

/// One ACTIVE leader as the Organization-level steps see it.
#[derive(Debug, Clone)]
pub(super) struct Leader {
    pub(super) team_id: Uuid,
    pub(super) team_name: String,
    pub(super) actor: MotionParticipant,
    pub(super) leadership_revision: u64,
    pub(super) joined_at_ms: i64,
    pub(super) open_recall: bool,
    pub(super) open_review: bool,
    /// The unresponsive rule over its `ORCHESTRATOR_BALLOT` acts.
    pub(super) unresponsive: bool,
    /// Its own work in its own Team since it joined.
    pub(super) work: SuccessorWork,
    pub(super) qualification: Result<(), SuccessorDisqualification>,
}

impl Leader {
    pub(super) const fn standing(&self) -> ElectorStanding {
        if self.unresponsive {
            ElectorStanding::Unresponsive
        } else {
            ElectorStanding::Counted
        }
    }

    /// A blocked leader cannot stand and is no verifier.
    pub(super) const fn eligibility(&self) -> MemberEligibility {
        if self.open_recall {
            MemberEligibility::OpenRecall
        } else if self.open_review {
            MemberEligibility::OpenRecallReview
        } else if self.unresponsive {
            MemberEligibility::Unresponsive
        } else {
            MemberEligibility::Eligible
        }
    }
}

pub(super) fn leaders(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Vec<Leader>, OperationsError> {
    let mut statement = connection.prepare(LEADERS_SQL)?;
    let rows = statement
        .query_map(params![organization_id.into_uuid().as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, Vec<u8>>(3)?,
                count(row, 4, LABEL),
                row.get::<_, i64>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, i64>(7)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    rows.into_iter()
        .map(
            |(team, team_name, participation, profile, revision, joined_at_ms, recall, review)| {
                let team_id = decode_uuid(team)?;
                let participation_id = decode_participation(participation)?;
                let work = work(
                    connection,
                    organization_id,
                    team_id,
                    participation_id,
                    joined_at_ms,
                )?;
                Ok(Leader {
                    team_id,
                    team_name,
                    actor: MotionParticipant {
                        participation_id,
                        profile_id: decode_profile(profile)?,
                    },
                    leadership_revision: revision?,
                    joined_at_ms,
                    open_recall: recall == 1,
                    open_review: review == 1,
                    unresponsive: member_unresponsive(
                        connection,
                        organization_id,
                        participation_id,
                        StandingScope::Organization,
                    )?,
                    work,
                    qualification: qualify_successor(work, false),
                })
            },
        )
        .collect()
}

/// A listed candidate is still a valid option: the ACTIVE leader of its
/// Team at the revision it was frozen with and a JOINED member of it, no
/// recall or recall review OPEN against it, and a member of no other Team.
/// A broken membership drops the candidate instead of failing the seating.
pub(super) fn valid_option(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
    leadership_revision: u64,
    participation: MotionParticipant,
) -> Result<bool, OperationsError> {
    Ok(connection
        .query_row(
            VALID_OPTION_SQL,
            params![
                organization_id.into_uuid().as_bytes(),
                team_id.as_bytes(),
                signed(leadership_revision)?,
                participation.participation_id.into_uuid().as_bytes()
            ],
            |_| Ok(()),
        )
        .optional()?
        .is_some())
}

/// A Team's name now, for views.
pub(super) fn team_name(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Option<String>, OperationsError> {
    Ok(connection
        .query_row(
            TEAM_NAME_SQL,
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| row.get::<_, String>(0),
        )
        .optional()?)
}
