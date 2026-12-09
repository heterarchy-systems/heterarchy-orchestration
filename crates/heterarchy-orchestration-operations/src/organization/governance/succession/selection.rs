//! The OPEN selection of a Team as the system steps see it.

use heterarchy_orchestration_policy::organization_governance::succession::team_may_have_leader;
use uuid::Uuid;

use crate::OperationsError;
use crate::pg_db::{Connection, OptionalExtension, params};

use super::super::super::mission::{decode_participation, decode_profile, decode_uuid};
use super::super::super::types::OrganizationId;
use super::super::projection::count;
use super::super::types::MotionParticipant;
use super::types::SelectionPhase;
use super::work::team_facts;

const OPEN_SELECTION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT s.selection_id,s.phase,s.leadership_revision_at_open,s.statements_deadline_ms,s.verification_deadline_ms,s.verifier_participation_id,p.agent_profile_id FROM ops_org_successor_selections AS s JOIN ops_workspace_participations AS p ON p.workspace_id=s.organization_id AND p.participation_id=s.verifier_participation_id WHERE s.organization_id=?1 AND s.team_id=?2 AND s.state='OPEN'",
)
.as_str();
const WAITING_TURNS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM ops_org_governance_turns WHERE selection_id=?1 AND state IN('PENDING','DISPATCHED')",
)
.as_str();

pub(super) struct OpenSelection {
    pub(super) selection_id: Uuid,
    pub(super) organization_id: OrganizationId,
    pub(super) team_id: Uuid,
    pub(super) phase: SelectionPhase,
    pub(super) leadership_revision_at_open: u64,
    pub(super) statements_deadline_ms: i64,
    pub(super) verification_deadline_ms: i64,
    pub(super) verifier: MotionParticipant,
}

impl OpenSelection {
    pub(super) fn has_waiting_turns(
        &self,
        connection: &Connection,
    ) -> Result<bool, OperationsError> {
        let waiting: i64 = connection.query_row(
            WAITING_TURNS_SQL,
            params![self.selection_id.as_bytes()],
            |row| row.get(0),
        )?;
        Ok(waiting > 0)
    }

    /// The Team is still ACTIVE at the leadership revision the selection
    /// opened against.
    pub(super) fn still_current(&self, connection: &Connection) -> Result<bool, OperationsError> {
        let team = team_facts(connection, self.organization_id, self.team_id)?
            .ok_or(OperationsError::Corrupt("organization successor team"))?;
        Ok(team.active
            && team.leadership_revision == self.leadership_revision_at_open
            && team_may_have_leader(team.joined_members))
    }
}

pub(super) fn open_selection(
    connection: &Connection,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Option<OpenSelection>, OperationsError> {
    let label = "organization successor selection";
    let row = connection
        .query_row(
            OPEN_SELECTION_SQL,
            params![organization_id.into_uuid().as_bytes(), team_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, String>(1)?,
                    count(row, 2, label),
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, Vec<u8>>(5)?,
                    row.get::<_, Vec<u8>>(6)?,
                ))
            },
        )
        .optional()?;
    let Some((selection, phase, revision, statements, verification, verifier, profile)) = row
    else {
        return Ok(None);
    };
    Ok(Some(OpenSelection {
        selection_id: decode_uuid(selection)?,
        organization_id,
        team_id,
        phase: SelectionPhase::decode(&phase)?,
        leadership_revision_at_open: revision?,
        statements_deadline_ms: statements,
        verification_deadline_ms: verification,
        verifier: MotionParticipant {
            participation_id: decode_participation(verifier)?,
            profile_id: decode_profile(profile)?,
        },
    }))
}
