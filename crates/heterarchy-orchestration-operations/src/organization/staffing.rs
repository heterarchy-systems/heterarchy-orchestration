//! Organization-Team staffing of a `DagRun` and the Team projection of runs.
//!
//! An Organization-staffed run binds the observed Team revision, Team
//! leadership revision, Organization revision and a roster digest. A run has
//! at most one Team binding: either the legacy Workspace binding or this
//! Organization binding, each insert checking the other in one transaction.
//!
//! Staffed member participant ids are synthesized by the caller and are never
//! registered Workspace participants, so settlement awards them no
//! `WorkCredit` in the run Workspace in this slice.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::pg_db::{Connection, OptionalExtension, Transaction, params};
use crate::{OperationsError, TeamState, WorkspaceParticipationId, wire};

use super::authority::require_profile_authority;
use super::registry::load_organization;
use super::teams::load_team_view;
use super::types::{OrganizationError, OrganizationId, OrganizationRecord, OrganizationTeamView};

const ROSTER_DIGEST_DOMAIN: &[u8] = b"heterarchy.orchestration.org-dag-run-roster.v1\0";

const SELECT_RUN_EXISTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_dag_runs WHERE workspace_id=?1 AND dag_run_id=?2)",
)
.as_str();
const EXISTS_LEGACY_BINDING_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_dag_run_organization_bindings WHERE dag_run_id=?1)",
)
.as_str();
pub(crate) const EXISTS_ORGANIZATION_STAFFING_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_dag_run_staffing WHERE dag_run_id=?1)",
)
.as_str();
const SELECT_STAFFING_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT run_workspace_id,organization_id,team_id,coordinator_kind,coordinator_participation_id,team_revision,team_leadership_revision,org_revision,roster_digest,bound_at_ms FROM ops_org_dag_run_staffing WHERE dag_run_id=?1",
)
.as_str();
const INSERT_STAFFING_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_dag_run_staffing(dag_run_id,run_workspace_id,organization_id,team_id,coordinator_kind,coordinator_participation_id,team_revision,team_leadership_revision,org_revision,roster_digest,bound_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
)
.as_str();
const INSERT_STAFFING_MEMBER_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_dag_run_staffing_members(dag_run_id,participation_id,participant_id,role_kind) VALUES(?1,?2,?3,?4)",
)
.as_str();
const SELECT_LEGACY_TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT team_id FROM ops_dag_run_organization_bindings WHERE workspace_id=?1 AND dag_run_id=?2",
)
.as_str();
const SELECT_ORGANIZATION_TEAM_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT team_id,organization_id FROM ops_org_dag_run_staffing WHERE run_workspace_id=?1 AND dag_run_id=?2",
)
.as_str();
const LIST_LEGACY_TEAMS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT dag_run_id,team_id FROM ops_dag_run_organization_bindings WHERE workspace_id=?1",
)
.as_str();
const LIST_ORGANIZATION_TEAMS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT dag_run_id,team_id,organization_id FROM ops_org_dag_run_staffing WHERE run_workspace_id=?1",
)
.as_str();

/// Consistent read of one Organization Team for `DagRun` staffing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrganizationTeamStaffingSnapshot {
    pub organization: OrganizationRecord,
    pub team: OrganizationTeamView,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrganizationTeamStaffingRead {
    OrganizationNotFound,
    ProjectMismatch,
    TeamNotFound,
    TeamNotActive,
    Ready(Box<OrganizationTeamStaffingSnapshot>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationStaffingCoordinatorKind {
    /// The ACTIVE Team Leader coordinates.
    TeamLeader,
    /// The Orchestrator coordinates the Team as an external non-member.
    Orchestrator,
}

impl OrganizationStaffingCoordinatorKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::TeamLeader => "TEAM_LEADER",
            Self::Orchestrator => "ORCHESTRATOR",
        }
    }

    fn decode(value: &str) -> Result<Self, OperationsError> {
        match value {
            "TEAM_LEADER" => Ok(Self::TeamLeader),
            "ORCHESTRATOR" => Ok(Self::Orchestrator),
            _ => Err(OperationsError::Corrupt(
                "organization staffing coordinator",
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrganizationStaffingRole {
    Coordinator,
    Worker,
}

impl OrganizationStaffingRole {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Coordinator => "COORDINATOR",
            Self::Worker => "WORKER",
        }
    }
}

/// One staffed participation and its run-local synthesized participant id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrganizationStaffingMember {
    pub participation_id: WorkspaceParticipationId,
    pub participant_id: Uuid,
    pub role: OrganizationStaffingRole,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindDagRunOrganizationStaffingCommand {
    pub dag_run_id: Uuid,
    pub run_workspace_id: WorkspaceId,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub coordinator_kind: OrganizationStaffingCoordinatorKind,
    pub coordinator_participation_id: WorkspaceParticipationId,
    pub team_revision: u64,
    pub team_leadership_revision: u64,
    pub organization_revision: u64,
    pub members: Vec<OrganizationStaffingMember>,
    pub bound_at_ms: i64,
}

/// Durable Organization staffing binding of one `DagRun`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DagRunOrganizationStaffingRecord {
    pub dag_run_id: Uuid,
    pub run_workspace_id: WorkspaceId,
    pub organization_id: OrganizationId,
    pub team_id: Uuid,
    pub coordinator_kind: OrganizationStaffingCoordinatorKind,
    pub coordinator_participation_id: WorkspaceParticipationId,
    pub team_revision: u64,
    pub team_leadership_revision: u64,
    pub organization_revision: u64,
    pub roster_digest: [u8; 32],
    pub bound_at_ms: i64,
}

/// Team projection of a `DagRun`: the bound Team and, for an Organization
/// binding, its Organization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DagRunTeamRef {
    pub team_id: Uuid,
    pub organization_id: Option<Uuid>,
}

pub(super) fn staffing_snapshot(
    connection: &Connection,
    organization_id: OrganizationId,
    run_workspace_id: Option<WorkspaceId>,
    team_id: Uuid,
) -> Result<OrganizationTeamStaffingRead, OperationsError> {
    match require_profile_authority(connection, organization_id) {
        Ok(_) => {}
        Err(OrganizationError::Operations(error)) => return Err(error),
        Err(_) => return Ok(OrganizationTeamStaffingRead::OrganizationNotFound),
    }
    let Some(organization) = load_organization(connection, organization_id)? else {
        return Ok(OrganizationTeamStaffingRead::OrganizationNotFound);
    };
    if let Some(run_workspace_id) = run_workspace_id
        && organization.workspace_id() != Some(run_workspace_id)
    {
        return Ok(OrganizationTeamStaffingRead::ProjectMismatch);
    }
    let Some(team) = load_team_view(connection, organization_id, team_id)? else {
        return Ok(OrganizationTeamStaffingRead::TeamNotFound);
    };
    if team.team().state() != TeamState::Active {
        return Ok(OrganizationTeamStaffingRead::TeamNotActive);
    }
    Ok(OrganizationTeamStaffingRead::Ready(Box::new(
        OrganizationTeamStaffingSnapshot { organization, team },
    )))
}

fn roster_digest(members: &[OrganizationStaffingMember]) -> [u8; 32] {
    let mut ordered: Vec<&OrganizationStaffingMember> = members.iter().collect();
    ordered.sort_by_key(|member| member.participation_id.into_uuid());
    let mut hasher = Sha256::new();
    hasher.update(ROSTER_DIGEST_DOMAIN);
    for member in ordered {
        hasher.update(member.participation_id.into_uuid().as_bytes());
        hasher.update(member.participant_id.as_bytes());
        hasher.update(member.role.as_str().as_bytes());
        hasher.update([0_u8]);
    }
    hasher.finalize().into()
}

fn validate_bind(command: &BindDagRunOrganizationStaffingCommand) -> Result<(), OrganizationError> {
    if command.dag_run_id.is_nil()
        || command.run_workspace_id.into_uuid().is_nil()
        || command.team_id.is_nil()
        || command.team_revision == 0
        || command.team_leadership_revision == 0
        || command.organization_revision == 0
        || command.bound_at_ms < 0
    {
        return Err(OrganizationError::InvalidInput(
            "organization staffing binding",
        ));
    }
    let mut participations = BTreeSet::new();
    let mut participants = BTreeSet::new();
    let mut coordinators = 0_usize;
    for member in &command.members {
        if member.participant_id.is_nil()
            || !participations.insert(member.participation_id)
            || !participants.insert(member.participant_id)
        {
            return Err(OrganizationError::InvalidInput(
                "organization staffing roster",
            ));
        }
        if member.role == OrganizationStaffingRole::Coordinator {
            coordinators = coordinators.saturating_add(1);
            if member.participation_id != command.coordinator_participation_id {
                return Err(OrganizationError::InvalidInput(
                    "organization staffing coordinator",
                ));
            }
        }
    }
    if coordinators != 1 {
        return Err(OrganizationError::InvalidInput(
            "organization staffing coordinator",
        ));
    }
    Ok(())
}

/// The bound roster must be exactly the observed Team: its coordinator and
/// every joined non-leader member as a Worker.
fn ensure_observed_roster(
    command: &BindDagRunOrganizationStaffingCommand,
    organization: &OrganizationRecord,
    team: &OrganizationTeamView,
) -> Result<(), OrganizationError> {
    if team.team().state() != TeamState::Active {
        return Err(OrganizationError::TeamNotActive);
    }
    if team.team().revision() != command.team_revision
        || team.leadership().revision() != command.team_leadership_revision
        || organization.revision() != command.organization_revision
    {
        return Err(OrganizationError::StaleTeamRevision);
    }
    let leader = team.leadership().leader();
    let expected_coordinator = match command.coordinator_kind {
        OrganizationStaffingCoordinatorKind::TeamLeader => leader
            .map(|leader| leader.participation_id)
            .ok_or(OrganizationError::StaleTeamRevision)?,
        OrganizationStaffingCoordinatorKind::Orchestrator => {
            organization.orchestrator_participation_id()
        }
    };
    if expected_coordinator != command.coordinator_participation_id {
        return Err(OrganizationError::StaleTeamRevision);
    }
    let expected_workers: BTreeSet<WorkspaceParticipationId> = team
        .members()
        .iter()
        .map(crate::TeamMemberRecord::participation_id)
        .filter(|participation| *participation != expected_coordinator)
        .collect();
    let bound_workers: BTreeSet<WorkspaceParticipationId> = command
        .members
        .iter()
        .filter(|member| member.role == OrganizationStaffingRole::Worker)
        .map(|member| member.participation_id)
        .collect();
    if expected_workers != bound_workers {
        return Err(OrganizationError::StaleTeamRevision);
    }
    Ok(())
}

pub(super) fn bind_staffing(
    transaction: &Transaction<'_>,
    command: &BindDagRunOrganizationStaffingCommand,
) -> Result<DagRunOrganizationStaffingRecord, OrganizationError> {
    validate_bind(command)?;
    let digest = roster_digest(&command.members);
    let run_exists: bool = transaction.query_row(
        SELECT_RUN_EXISTS_SQL,
        params![
            command.run_workspace_id.into_uuid().as_bytes(),
            command.dag_run_id.as_bytes()
        ],
        |row| row.get(0),
    )?;
    if !run_exists {
        return Err(OperationsError::Conflict("organization staffing run").into());
    }
    let legacy: bool = transaction.query_row(
        EXISTS_LEGACY_BINDING_SQL,
        params![command.dag_run_id.as_bytes()],
        |row| row.get(0),
    )?;
    if legacy {
        return Err(OperationsError::Conflict("dag_run already has a legacy team binding").into());
    }
    let expected = DagRunOrganizationStaffingRecord {
        dag_run_id: command.dag_run_id,
        run_workspace_id: command.run_workspace_id,
        organization_id: command.organization_id,
        team_id: command.team_id,
        coordinator_kind: command.coordinator_kind,
        coordinator_participation_id: command.coordinator_participation_id,
        team_revision: command.team_revision,
        team_leadership_revision: command.team_leadership_revision,
        organization_revision: command.organization_revision,
        roster_digest: digest,
        bound_at_ms: command.bound_at_ms,
    };
    if let Some(existing) = load_staffing(transaction, command.dag_run_id)? {
        let replay = DagRunOrganizationStaffingRecord {
            bound_at_ms: existing.bound_at_ms,
            ..expected
        };
        if replay == existing {
            return Ok(existing);
        }
        return Err(OperationsError::Conflict("dag_run organization staffing mismatch").into());
    }
    require_profile_authority(transaction, command.organization_id)?;
    let organization = load_organization(transaction, command.organization_id)?
        .ok_or(OrganizationError::OrganizationNotFound)?;
    if organization.workspace_id() != Some(command.run_workspace_id) {
        return Err(OrganizationError::ProjectMismatch);
    }
    let team = load_team_view(transaction, command.organization_id, command.team_id)?
        .ok_or(OrganizationError::TeamNotFound)?;
    ensure_observed_roster(command, &organization, &team)?;
    insert_staffing(transaction, &expected, &command.members)?;
    Ok(expected)
}

fn insert_staffing(
    transaction: &Transaction<'_>,
    record: &DagRunOrganizationStaffingRecord,
    members: &[OrganizationStaffingMember],
) -> Result<(), OperationsError> {
    let revision = |value: u64| {
        i64::try_from(value).map_err(|_| OperationsError::Bounds("organization staffing revision"))
    };
    transaction.execute(
        INSERT_STAFFING_SQL,
        params![
            record.dag_run_id.as_bytes(),
            record.run_workspace_id.into_uuid().as_bytes(),
            record.organization_id.into_uuid().as_bytes(),
            record.team_id.as_bytes(),
            record.coordinator_kind.as_str(),
            record.coordinator_participation_id.into_uuid().as_bytes(),
            revision(record.team_revision)?,
            revision(record.team_leadership_revision)?,
            revision(record.organization_revision)?,
            record.roster_digest.as_slice(),
            record.bound_at_ms,
        ],
    )?;
    for member in members {
        transaction.execute(
            INSERT_STAFFING_MEMBER_SQL,
            params![
                record.dag_run_id.as_bytes(),
                member.participation_id.into_uuid().as_bytes(),
                member.participant_id.as_bytes(),
                member.role.as_str(),
            ],
        )?;
    }
    Ok(())
}

type RawStaffingRow = (
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
    String,
    Vec<u8>,
    i64,
    i64,
    i64,
    Vec<u8>,
    i64,
);

fn load_staffing(
    connection: &Connection,
    dag_run_id: Uuid,
) -> Result<Option<DagRunOrganizationStaffingRecord>, OperationsError> {
    let raw: Option<RawStaffingRow> = connection
        .query_row(SELECT_STAFFING_SQL, params![dag_run_id.as_bytes()], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
                row.get(9)?,
            ))
        })
        .optional()?;
    let Some((
        raw_ws,
        raw_org,
        raw_team,
        coordinator_kind,
        raw_coordinator,
        team_revision,
        leadership_revision,
        org_revision,
        raw_digest,
        bound_at_ms,
    )) = raw
    else {
        return Ok(None);
    };
    let revision = |value: i64| {
        u64::try_from(value)
            .ok()
            .filter(|value| *value >= 1)
            .ok_or(OperationsError::Corrupt("organization staffing revision"))
    };
    Ok(Some(DagRunOrganizationStaffingRecord {
        dag_run_id,
        run_workspace_id: WorkspaceId::from_uuid(Uuid::from_bytes(wire::id(raw_ws)?)),
        organization_id: OrganizationId::from_uuid(Uuid::from_bytes(wire::id(raw_org)?))
            .map_err(|_| OperationsError::Corrupt("organization staffing organization"))?,
        team_id: Uuid::from_bytes(wire::id(raw_team)?),
        coordinator_kind: OrganizationStaffingCoordinatorKind::decode(&coordinator_kind)?,
        coordinator_participation_id: WorkspaceParticipationId::from_uuid(Uuid::from_bytes(
            wire::id(raw_coordinator)?,
        ))?,
        team_revision: revision(team_revision)?,
        team_leadership_revision: revision(leadership_revision)?,
        organization_revision: revision(org_revision)?,
        roster_digest: raw_digest
            .try_into()
            .map_err(|_| OperationsError::Corrupt("organization staffing digest"))?,
        bound_at_ms,
    }))
}

#[cfg(test)]
pub(super) fn staffing_record(
    connection: &Connection,
    dag_run_id: Uuid,
) -> Result<Option<DagRunOrganizationStaffingRecord>, OperationsError> {
    load_staffing(connection, dag_run_id)
}

pub(super) fn team_ref(
    connection: &Connection,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Option<DagRunTeamRef>, OperationsError> {
    let ws = workspace_id.into_uuid();
    let legacy: Option<Vec<u8>> = connection
        .query_row(
            SELECT_LEGACY_TEAM_SQL,
            params![ws.as_bytes(), dag_run_id.as_bytes()],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(raw_team) = legacy {
        return Ok(Some(DagRunTeamRef {
            team_id: Uuid::from_bytes(wire::id(raw_team)?),
            organization_id: None,
        }));
    }
    let organization: Option<(Vec<u8>, Vec<u8>)> = connection
        .query_row(
            SELECT_ORGANIZATION_TEAM_SQL,
            params![ws.as_bytes(), dag_run_id.as_bytes()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    organization
        .map(|(raw_team, raw_org)| {
            Ok(DagRunTeamRef {
                team_id: Uuid::from_bytes(wire::id(raw_team)?),
                organization_id: Some(Uuid::from_bytes(wire::id(raw_org)?)),
            })
        })
        .transpose()
}

pub(super) fn team_refs(
    connection: &Connection,
    workspace_id: WorkspaceId,
    dag_run_ids: &[Uuid],
) -> Result<BTreeMap<Uuid, DagRunTeamRef>, OperationsError> {
    let filter: BTreeSet<Uuid> = dag_run_ids.iter().copied().collect();
    let mut out = BTreeMap::new();
    if filter.is_empty() {
        return Ok(out);
    }
    let ws = workspace_id.into_uuid();
    let mut legacy = connection.prepare(LIST_LEGACY_TEAMS_SQL)?;
    let legacy_rows = legacy
        .query_map(params![ws.as_bytes()], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(legacy);
    for (raw_run, raw_team) in legacy_rows {
        let run_id = Uuid::from_bytes(wire::id(raw_run)?);
        if filter.contains(&run_id) {
            out.insert(
                run_id,
                DagRunTeamRef {
                    team_id: Uuid::from_bytes(wire::id(raw_team)?),
                    organization_id: None,
                },
            );
        }
    }
    let mut organization = connection.prepare(LIST_ORGANIZATION_TEAMS_SQL)?;
    let organization_rows = organization
        .query_map(params![ws.as_bytes()], |row| {
            Ok((
                row.get::<_, Vec<u8>>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Vec<u8>>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    drop(organization);
    for (raw_run, raw_team, raw_org) in organization_rows {
        let run_id = Uuid::from_bytes(wire::id(raw_run)?);
        if filter.contains(&run_id) && !out.contains_key(&run_id) {
            out.insert(
                run_id,
                DagRunTeamRef {
                    team_id: Uuid::from_bytes(wire::id(raw_team)?),
                    organization_id: Some(Uuid::from_bytes(wire::id(raw_org)?)),
                },
            );
        }
    }
    Ok(out)
}
