//! Native Organization registry, profile-only participation and capacity.

use forge_domain::{TimestampMillis, WorkspaceId};
use heterarchy_orchestration_sessions::AgentProfileId;
use uuid::Uuid;

use crate::pg_db::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use crate::{OperationsError, WorkspaceParticipationId, wire};

use super::authority::{ProfileGoverned, ensure_unused_scope, governance_authority};
use super::requests::{
    OrganizationOperation, PayloadDigest, RequestLookup, lookup_request, record_request,
};
use super::types::{
    ArchiveOrganizationCommand, CreateOrganizationCommand, MAX_ORGANIZATION_DISPLAY_NAME_CHARS,
    MAX_ORGANIZATION_PURPOSE_CHARS, MAX_ORGANIZATIONS_PER_READ, OrganizationActivity,
    OrganizationArchiveReceipt, OrganizationCapacity, OrganizationCreateReceipt, OrganizationError,
    OrganizationId, OrganizationRecord, OrganizationState, WorkspaceOrganizationRead,
};

/// Domain-separated `UUIDv5` namespace for deterministic profile-only
/// participation identities inside one Organization.
const ORGANIZATION_PARTICIPATION_NAMESPACE: Uuid =
    Uuid::from_u128(0x3f8a_51c2_7d64_4b0e_a9d3_1c57_e2b8_6f40);

macro_rules! organization_select {
    ($tail:literal) => {
        concat!(
            "SELECT r.organization_id,r.display_name,r.purpose,r.state,r.revision,p.agent_profile_id,r.orchestrator_participation_id,r.created_at_ms,r.updated_at_ms,l.workspace_id FROM ops_org_registry AS r JOIN ops_workspace_participations AS p ON p.workspace_id=r.organization_id AND p.participation_id=r.orchestrator_participation_id LEFT JOIN ops_org_workspace_links AS l ON l.organization_id=r.organization_id ",
            $tail
        )
    };
}

const SELECT_ORGANIZATION_SQL: &str =
    crate::static_sql::StaticSql::dml(organization_select!("WHERE r.organization_id=?1")).as_str();
const SELECT_ACTIVE_WORKSPACE_ORGANIZATIONS_SQL: &str =
    crate::static_sql::StaticSql::dml(organization_select!(
        "WHERE l.workspace_id=?1 AND r.state='ACTIVE' ORDER BY r.organization_id ASC LIMIT 2"
    ))
    .as_str();
const LIST_ORGANIZATIONS_SQL: &str = crate::static_sql::StaticSql::dml(organization_select!(
    "ORDER BY r.created_at_ms ASC, r.organization_id ASC LIMIT ?1"
))
.as_str();
const SELECT_WORKSPACE_SCOPE_STATE_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT state FROM ops_workspace_scope_registry WHERE workspace_id=?1",
)
.as_str();
const EXISTS_ACTIVE_WORKSPACE_ORGANIZATION_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_workspace_links AS l JOIN ops_org_registry AS r ON r.organization_id=l.organization_id WHERE l.workspace_id=?1 AND r.state='ACTIVE')",
)
.as_str();
const INSERT_ORGANIZATION_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_registry(organization_id,display_name,purpose,state,orchestrator_participation_id,revision,create_request_id,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,'ACTIVE',?4,1,?5,?6,?6)",
)
.as_str();
const INSERT_WORKSPACE_LINK_SQL: &str = crate::static_sql::StaticSql::dml(
    "INSERT INTO ops_org_workspace_links(organization_id,workspace_id,request_id,linked_at_ms) VALUES(?1,?2,?3,?4)",
)
.as_str();
const ARCHIVE_ORGANIZATION_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_registry SET state='ARCHIVED',updated_at_ms=MAX(updated_at_ms,?2) WHERE organization_id=?1 AND state='ACTIVE'",
)
.as_str();
const DISMISS_PENDING_RECALL_SIGNALS_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_recall_signals SET state='DISMISSED',close_reason='ORGANIZATION_ARCHIVED',closed_at_ms=MAX(detected_at_ms,?2),retry_after_ms=NULL WHERE organization_id=?1 AND state='PENDING'",
)
.as_str();
const DISMISS_PENDING_ORCHESTRATOR_SIGNALS_SQL: &str = crate::static_sql::StaticSql::dml(
    "UPDATE ops_org_orchestrator_signals SET state='DISMISSED',close_reason='ORGANIZATION_ARCHIVED',closed_at_ms=MAX(detected_at_ms,?2),retry_after_ms=NULL WHERE organization_id=?1 AND state='PENDING'",
)
.as_str();
const ORGANIZATION_ACTIVITY_SQL: &str = crate::static_sql::StaticSql::dml(
    "SELECT (SELECT COUNT(*) FROM ops_org_dag_run_staffing AS s JOIN ops_dag_runs AS dr ON dr.dag_run_id=s.dag_run_id WHERE s.organization_id=?1 AND dr.state IN('ACTIVE','CONVERGING','CANDIDATE_READY')), (SELECT COUNT(*) FROM ops_org_missions WHERE organization_id=?1 AND state='OPEN'), (SELECT COUNT(*) FROM ops_org_motions WHERE organization_id=?1 AND state='OPEN') + (SELECT COUNT(*) FROM ops_org_successor_selections WHERE organization_id=?1 AND state='OPEN') + (SELECT COUNT(*) FROM ops_org_owner_decisions WHERE organization_id=?1 AND state='OPEN') + (SELECT COUNT(*) FROM ops_org_orchestrator_motions WHERE organization_id=?1 AND state='OPEN') + (SELECT COUNT(*) FROM ops_org_orchestrator_selections WHERE organization_id=?1 AND state='OPEN') + (SELECT COUNT(*) FROM ops_org_orchestrator_decisions WHERE organization_id=?1 AND state='OPEN') + (SELECT COUNT(*) FROM ops_org_orchestrator_replacements WHERE organization_id=?1 AND state='PENDING'), (SELECT COUNT(*) FROM ops_org_governance_turns WHERE organization_id=?1 AND state='DISPATCHED')",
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
    Option<Vec<u8>>,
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
        raw_workspace,
    ) = raw;
    let organization_id = OrganizationId::from_uuid(Uuid::from_bytes(wire::id(raw_org)?))
        .map_err(|_| OperationsError::Corrupt("organization identity"))?;
    let orchestrator_profile_id =
        AgentProfileId::from_uuid(Uuid::from_bytes(wire::id(raw_profile)?))
            .map_err(|_| OperationsError::Corrupt("organization orchestrator profile"))?;
    let orchestrator_participation_id =
        WorkspaceParticipationId::from_uuid(Uuid::from_bytes(wire::id(raw_participation)?))?;
    let workspace_id = match raw_workspace {
        Some(bytes) => {
            let uuid = Uuid::from_bytes(wire::id(bytes)?);
            if uuid.is_nil() || uuid == organization_id.into_uuid() {
                return Err(OperationsError::Corrupt("organization workspace link"));
            }
            Some(WorkspaceId::from_uuid(uuid))
        }
        None => None,
    };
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
        workspace_id,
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
        row.get(9)?,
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

fn activity_count(value: i64) -> Result<u64, OperationsError> {
    u64::try_from(value).map_err(|_| OperationsError::Corrupt("organization activity count"))
}

pub(super) fn organization_activity(
    connection: &Connection,
    organization_id: OrganizationId,
) -> Result<OrganizationActivity, OperationsError> {
    let (running_runs, open_missions, open_governance, dispatched_turns): (i64, i64, i64, i64) =
        connection.query_row(
            ORGANIZATION_ACTIVITY_SQL,
            params![organization_id.into_uuid().as_bytes()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    Ok(OrganizationActivity {
        running_runs: activity_count(running_runs)?,
        open_missions: activity_count(open_missions)?,
        open_governance: activity_count(open_governance)?,
        dispatched_turns: activity_count(dispatched_turns)?,
    })
}

pub(crate) fn load_active_workspace_organization(
    connection: &Connection,
    workspace_id: WorkspaceId,
) -> Result<Option<OrganizationRecord>, OperationsError> {
    let mut statement = connection.prepare(SELECT_ACTIVE_WORKSPACE_ORGANIZATIONS_SQL)?;
    let rows = statement
        .query_map(params![workspace_id.into_uuid().as_bytes()], read_raw_row)?
        .collect::<Result<Vec<_>, _>>()?;
    drop(statement);
    match rows.as_slice() {
        [] => Ok(None),
        [_] => {
            let Some(raw) = rows.into_iter().next() else {
                return Err(OperationsError::Corrupt("workspace organization row"));
            };
            let organization = decode_organization_row(raw)?;
            governance_authority(connection, organization.organization_id().scope())?;
            if organization.workspace_id() != Some(workspace_id)
                || organization.state() != OrganizationState::Active
            {
                return Err(OperationsError::Corrupt("workspace organization link"));
            }
            Ok(Some(organization))
        }
        [_, _, ..] => Err(OperationsError::Corrupt(
            "multiple active organizations for workspace",
        )),
    }
}

pub(super) fn workspace_organization(
    connection: &Connection,
    workspace_id: WorkspaceId,
) -> Result<WorkspaceOrganizationRead, OperationsError> {
    let Some(organization) = load_active_workspace_organization(connection, workspace_id)? else {
        return Ok(WorkspaceOrganizationRead {
            workspace_id,
            organization: None,
            activity: None,
        });
    };
    let activity = organization_activity(connection, organization.organization_id())?;
    Ok(WorkspaceOrganizationRead {
        workspace_id,
        organization: Some(organization),
        activity: Some(activity),
    })
}

fn ensure_linkable_workspace(
    transaction: &Transaction<'_>,
    workspace_id: WorkspaceId,
) -> Result<(), OrganizationError> {
    let scope_state: Option<String> = transaction
        .query_row(
            SELECT_WORKSPACE_SCOPE_STATE_SQL,
            params![workspace_id.into_uuid().as_bytes()],
            |row| row.get(0),
        )
        .optional()?;
    match scope_state.as_deref() {
        Some("ACTIVE") => {}
        None | Some("UNREGISTERED") => return Err(OrganizationError::WorkspaceScopeNotActive),
        Some(_) => return Err(OperationsError::Corrupt("workspace scope state").into()),
    }
    let has_active_organization: bool = transaction.query_row(
        EXISTS_ACTIVE_WORKSPACE_ORGANIZATION_SQL,
        params![workspace_id.into_uuid().as_bytes()],
        |row| row.get(0),
    )?;
    if has_active_organization {
        return Err(OrganizationError::WorkspaceHasOrganization);
    }
    Ok(())
}

pub(super) fn create_organization(
    connection: &mut Connection,
    command: &CreateOrganizationCommand,
    profile_admissible: bool,
) -> Result<OrganizationCreateReceipt, OrganizationError> {
    if command.request_id.is_nil() {
        return Err(OrganizationError::InvalidInput("request identity"));
    }
    if command.workspace_id.into_uuid().is_nil() {
        return Err(OrganizationError::InvalidInput("workspace identity"));
    }
    validate_organization_text(&command.display_name, &command.purpose)?;
    let organization_id = command.organization_id;
    let workspace_id = command.workspace_id;
    let mut digest = PayloadDigest::new(OrganizationOperation::CreateOrganization, organization_id);
    digest
        .text(&command.display_name)
        .text(&command.purpose)
        .id(command.orchestrator_profile_id.into_uuid())
        .id(workspace_id.into_uuid());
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
    if organization_id.scope() == workspace_id {
        return Err(OrganizationError::ScopeConflict);
    }
    let governed = ensure_unused_scope(&transaction, organization_id)?;
    ensure_linkable_workspace(&transaction, workspace_id)?;
    if !profile_admissible {
        return Err(OrganizationError::ProfileNotFound);
    }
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
    transaction.execute(
        INSERT_WORKSPACE_LINK_SQL,
        params![
            organization_id.into_uuid().as_bytes(),
            workspace_id.into_uuid().as_bytes(),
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

pub(super) fn archive_organization(
    connection: &mut Connection,
    command: &ArchiveOrganizationCommand,
) -> Result<OrganizationArchiveReceipt, OrganizationError> {
    if command.request_id.is_nil() {
        return Err(OrganizationError::InvalidInput("request identity"));
    }
    let organization_id = command.organization_id;
    let digest =
        PayloadDigest::new(OrganizationOperation::ArchiveOrganization, organization_id).finish();

    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if lookup_request(
        &transaction,
        command.request_id,
        OrganizationOperation::ArchiveOrganization,
        organization_id,
        &digest,
    )? == RequestLookup::Replay
    {
        let organization = load_organization(&transaction, organization_id)?.ok_or(
            OperationsError::Corrupt("organization archive replay readback"),
        )?;
        super::commit_read(transaction)?;
        return Ok(OrganizationArchiveReceipt {
            organization,
            replayed: true,
        });
    }
    // Fails closed if mixed with legacy governance; ignores link presence so
    // unlinked pre-P1 Organizations can be archived.
    governance_authority(&transaction, organization_id.scope())?;
    let organization = load_organization(&transaction, organization_id)?
        .ok_or(OrganizationError::OrganizationNotFound)?;
    if organization.state() != OrganizationState::Active {
        return Err(OrganizationError::OrganizationArchived);
    }
    let activity = organization_activity(&transaction, organization_id)?;
    if activity.is_busy() {
        return Err(OrganizationError::OrganizationBusy(activity));
    }
    let observed_at_ms = command.observed_at.get();
    let updated = transaction.execute(
        ARCHIVE_ORGANIZATION_SQL,
        params![organization_id.into_uuid().as_bytes(), observed_at_ms],
    )?;
    if updated != 1 {
        return Err(OperationsError::Corrupt("organization archive update").into());
    }
    transaction.execute(
        DISMISS_PENDING_RECALL_SIGNALS_SQL,
        params![organization_id.into_uuid().as_bytes(), observed_at_ms],
    )?;
    transaction.execute(
        DISMISS_PENDING_ORCHESTRATOR_SIGNALS_SQL,
        params![organization_id.into_uuid().as_bytes(), observed_at_ms],
    )?;
    record_request(
        &transaction,
        command.request_id,
        OrganizationOperation::ArchiveOrganization,
        organization_id,
        &digest,
        organization.revision(),
        observed_at_ms,
    )?;
    let archived = load_organization(&transaction, organization_id)?
        .ok_or(OperationsError::Corrupt("organization archive readback"))?;
    super::commit_mutation(transaction, organization_id, command.request_id)?;
    Ok(OrganizationArchiveReceipt {
        organization: archived,
        replayed: false,
    })
}
