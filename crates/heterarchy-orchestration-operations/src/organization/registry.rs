//! Native Organization registry, profile-only participation and capacity.

use forge_domain::TimestampMillis;
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::pg_db::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use crate::{OperationsError, WorkspaceParticipationId, wire};

use super::authority::{ProfileGoverned, ensure_unused_scope};
use super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::types::{
    CreateOrganizationCommand, MAX_ORGANIZATION_DISPLAY_NAME_CHARS, MAX_ORGANIZATION_PURPOSE_CHARS,
    MAX_ORGANIZATIONS_PER_READ, OrganizationCapacity, OrganizationCreateReceipt, OrganizationError,
    OrganizationId, OrganizationRecord, OrganizationState,
};

/// Domain-separated `UUIDv5` namespace for deterministic profile-only
/// participation identities inside one Organization.
const ORGANIZATION_PARTICIPATION_NAMESPACE: Uuid =
    Uuid::from_u128(0x3f8a_51c2_7d64_4b0e_a9d3_1c57_e2b8_6f40);

macro_rules! organization_select {
    ($tail:literal) => {
        concat!(
            "SELECT r.organization_id,r.display_name,r.purpose,r.state,r.revision,p.agent_profile_id,r.orchestrator_participation_id,r.created_at_ms,r.updated_at_ms FROM ops_org_registry AS r JOIN ops_workspace_participations AS p ON p.workspace_id=r.organization_id AND p.participation_id=r.orchestrator_participation_id ",
            $tail
        )
    };
}

const SELECT_ORGANIZATION_SQL: &str =
    crate::static_sql::StaticSql::dml(organization_select!("WHERE r.organization_id=?1")).as_str();
const LIST_ORGANIZATIONS_SQL: &str = crate::static_sql::StaticSql::dml(organization_select!(
    "ORDER BY r.created_at_ms ASC, r.organization_id ASC LIMIT ?1"
))
.as_str();
const INSERT_ORGANIZATION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_registry(organization_id,display_name,purpose,state,orchestrator_participation_id,revision,create_request_id,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,'ACTIVE',?4,1,?5,?6,?6)",
)
.as_str();
const COUNT_TEAMS_SQL: &str =
    crate::static_sql::StaticSql::dml("SELECT COUNT(*) FROM ops_teams WHERE workspace_id=?1")
        .as_str();
const COUNT_AGENTS_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT COUNT(*) FROM (SELECT p.agent_profile_id AS profile_id FROM ops_team_members AS m JOIN ops_workspace_participations AS p ON p.workspace_id=m.workspace_id AND p.participation_id=m.participation_id WHERE m.workspace_id=?1 AND m.state='JOINED' UNION SELECT o.agent_profile_id AS profile_id FROM ops_org_registry AS r JOIN ops_workspace_participations AS o ON o.workspace_id=r.organization_id AND o.participation_id=r.orchestrator_participation_id WHERE r.organization_id=?1) AS agents",
)
.as_str();

type RawOrganizationRow = (
    Vec<u8>,
    String,
    String,
    String,
    i64,
    Vec<u8>,
    Vec<u8>,
    i64,
    i64,
);

fn decode_organization_row(raw: RawOrganizationRow) -> Result<OrganizationRecord, OperationsError> {
    let (
        raw_org,
        display_name,
        purpose,
        state,
        revision,
        raw_profile,
        raw_participation,
        created_at_ms,
        updated_at_ms,
    ) = raw;
    let organization_id = OrganizationId::from_uuid(Uuid::from_bytes(wire::id(raw_org)?))
        .map_err(|_| OperationsError::Corrupt("organization identity"))?;
    let orchestrator_profile_id =
        AgentProfileId::from_uuid(Uuid::from_bytes(wire::id(raw_profile)?))
            .map_err(|_| OperationsError::Corrupt("organization orchestrator profile"))?;
    let orchestrator_participation_id =
        WorkspaceParticipationId::from_uuid(Uuid::from_bytes(wire::id(raw_participation)?))?;
    let revision =
        u64::try_from(revision).map_err(|_| OperationsError::Corrupt("organization revision"))?;
    if revision == 0 || created_at_ms < 0 || updated_at_ms < created_at_ms {
        return Err(OperationsError::Corrupt("organization registry row"));
    }
    Ok(OrganizationRecord {
        organization_id,
        display_name,
        purpose,
        state: OrganizationState::decode(&state)?,
        revision,
        orchestrator_profile_id,
        orchestrator_participation_id,
        created_at_ms,
        updated_at_ms,
    })
}

fn read_raw_row(row: &crate::pg_db::Row<'_>) -> crate::pg_db::Result<RawOrganizationRow> {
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
    ))
}

pub(super) fn load_organization(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<Option<OrganizationRecord>, OperationsError> {
    connection
        .query_row(
            SELECT_ORGANIZATION_SQL,
            params![organization_id.into_uuid().as_bytes()],
            read_raw_row,
        )
        .optional()?
        .map(decode_organization_row)
        .transpose()
}

pub(super) fn list_organizations(
    connection: &Connection,
) -> Result<Vec<OrganizationRecord>, OperationsError> {
    let limit = i64::try_from(MAX_ORGANIZATIONS_PER_READ)
        .map_err(|_| OperationsError::Bounds("organization list"))?;
    let mut statement = connection.prepare(LIST_ORGANIZATIONS_SQL)?;
    let rows = statement
        .query_map(params![limit], read_raw_row)?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    rows.into_iter().map(decode_organization_row).collect()
}

pub(super) fn organization_capacity(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<OrganizationCapacity, OperationsError> {
    let scope = organization_id.into_uuid();
    let teams: i64 =
        connection.query_row(COUNT_TEAMS_SQL, params![scope.as_bytes()], |row| row.get(0))?;
    let agents: i64 = connection.query_row(COUNT_AGENTS_SQL, params![scope.as_bytes()], |row| {
        row.get(0)
    })?;
    Ok(OrganizationCapacity {
        teams_used: usize::try_from(teams)
            .map_err(|_| OperationsError::Corrupt("organization team count"))?,
        agents_used: usize::try_from(agents)
            .map_err(|_| OperationsError::Corrupt("organization agent count"))?,
    })
}

/// Resolve or create the profile-only participation of `profile_id` inside an
/// Organization. No Session, Activity or logical member is involved; the
/// identity is derived deterministically from `(organization, profile)`.
pub(super) fn ensure_profile_participation(
    transaction: &Transaction<'_>,
    governed: ProfileGoverned,
    profile_id: AgentProfileId,
    observed_at: TimestampMillis,
) -> Result<WorkspaceParticipationId, OperationsError> {
    let organization_id = governed.organization_id();
    let mut name = Vec::with_capacity(32);
    name.extend_from_slice(organization_id.into_uuid().as_bytes());
    name.extend_from_slice(profile_id.into_uuid().as_bytes());
    let proposed = WorkspaceParticipationId::from_uuid(Uuid::new_v5(
        &ORGANIZATION_PARTICIPATION_NAMESPACE,
        &name,
    ))?;
    let (participation_id, _) = crate::workspace_participation::resolve_or_create_participation(
        transaction,
        organization_id.scope(),
        profile_id,
        proposed,
        observed_at,
    )?;
    Ok(participation_id)
}

pub(super) fn validate_organization_text(
    display_name: &str,
    purpose: &str,
) -> Result<(), OrganizationError> {
    let name_chars = display_name.chars().count();
    if name_chars == 0
        || name_chars > MAX_ORGANIZATION_DISPLAY_NAME_CHARS
        || display_name.trim().is_empty()
        || display_name.contains(['\n', '\r'])
    {
        return Err(OrganizationError::InvalidInput("organization display name"));
    }
    if purpose.chars().count() > MAX_ORGANIZATION_PURPOSE_CHARS {
        return Err(OrganizationError::InvalidInput("organization purpose"));
    }
    Ok(())
}

pub(super) fn create_organization(
    connection: &mut Connection,
    command: &CreateOrganizationCommand,
) -> Result<OrganizationCreateReceipt, OrganizationError> {
    if command.request_id.is_nil() {
        return Err(OrganizationError::InvalidInput("request identity"));
    }
    validate_organization_text(&command.display_name, &command.purpose)?;
    let organization_id = command.organization_id;
    let mut digest = PayloadDigest::new(OrganizationOperation::CreateOrganization, organization_id);
    digest
        .text(&command.display_name)
        .text(&command.purpose)
        .id(command.orchestrator_profile_id.into_uuid());
    let digest = digest.finish();

    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if lookup_request(
        &transaction,
        command.request_id,
        OrganizationOperation::CreateOrganization,
        organization_id,
        &digest,
    )? == RequestLookup::Replay
    {
        let organization = load_organization(&transaction, organization_id)?
            .ok_or(OperationsError::Corrupt("organization replay readback"))?;
        super::commit_read(transaction)?;
        return Ok(OrganizationCreateReceipt {
            organization,
            replayed: true,
        });
    }
    let governed = ensure_unused_scope(&transaction, organization_id)?;
    let observed_at_ms = command.observed_at.get();
    let orchestrator_participation = ensure_profile_participation(
        &transaction,
        governed,
        command.orchestrator_profile_id,
        command.observed_at,
    )?;
    transaction.execute(
        INSERT_ORGANIZATION_SQL,
        params![
            organization_id.into_uuid().as_bytes(),
            command.display_name.as_str(),
            command.purpose.as_str(),
            orchestrator_participation.into_uuid().as_bytes(),
            command.request_id.as_bytes(),
            observed_at_ms,
        ],
    )?;
    record_request(
        &transaction,
        command.request_id,
        OrganizationOperation::CreateOrganization,
        organization_id,
        &digest,
        1,
        observed_at_ms,
    )?;
    let organization = load_organization(&transaction, organization_id)?
        .ok_or(OperationsError::Corrupt("organization insert readback"))?;
    super::commit_mutation(transaction, organization_id, command.request_id)?;
    Ok(OrganizationCreateReceipt {
        organization,
        replayed: false,
    })
}
